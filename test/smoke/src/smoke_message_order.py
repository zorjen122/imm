"""Verify group push ordering on the default loopback cluster."""

import json
import os
import re
import signal
import struct
import subprocess
import time
from contextlib import ExitStack

from imm_tcp_client import ImmClient, Operation, PushType, request_chat_auth, require, encode_envelope

G1, G2 = 8090, 8091
M1, M2 = 50055, 50056
GATEWAYS = (G1, G2)
MESSAGES = (M1, M2)
ADMIN = [] if os.geteuid() == 0 else ["sudo", "-n"]


def run(*args, env=None):
    return subprocess.check_output(args, text=True, env=env).strip()


def tc(*args):
    return run(*ADMIN, "tc", *args)


def connections():
    listeners = run(*ADMIN, "ss", "-Hlnpt")
    established = run(*ADMIN, "ss", "-Htnp", "state", "established")
    links = {}
    for gateway in GATEWAYS:
        pids = {
            int(pid)
            for line in listeners.splitlines()
            if line.split()[3].endswith(f":{gateway}")
            for pid in re.findall(r"pid=(\d+)", line)
        }
        require(len(pids) == 1, f"expected one gateway process on {gateway}, found {pids}")
        for message in MESSAGES:
            matches = []
            for line in established.splitlines():
                fields = line.split()
                if fields[3] != f"127.0.0.1:{message}":
                    continue
                if not pids.intersection(map(int, re.findall(r"pid=(\d+)", line))):
                    continue
                require(fields[2].startswith("127.0.0.1:"), f"non-loopback connection: {line}")
                matches.append(int(fields[2].rsplit(":", 1)[1]))
            require(len(matches) == 1, f"expected one RPC connection G:{gateway} -> M:{message}: {matches}")
            links[gateway, message] = matches[0]
    return links


def wait_connections():
    deadline = time.monotonic() + 15
    while True:
        try:
            return connections()
        except AssertionError:
            if time.monotonic() >= deadline:
                raise
            time.sleep(1)


def create_fixture():
    stamp = time.time_ns()
    sender, receiver_a, receiver_b = range(600000 + stamp % 100000, 600003 + stamp % 100000)
    uids = (sender, receiver_a, receiver_b)
    names = [f"order_{uid}_{stamp}" for uid in uids]
    group = 800000 + stamp % 100000
    # 群 ID 与会话 ID 取模结果不同，用于验证实际选路键。
    conversation = (980000000 + stamp % 10000000) ^ 1
    users = ",".join(f"({uid},'{name}','123456','{name}@example.com',NOW())"
                     for uid, name in zip(uids, names))
    profiles = ",".join(f"({uid},'Order',21,'test','/images/order.png')" for uid in uids)
    states = ",".join(f"({conversation},{uid},1)" for uid in uids)
    members = ",".join(f"({group},{uid},NOW())" for uid in uids)
    sql = f"""
START TRANSACTION;
INSERT INTO users (uid, username, password, email, createTime) VALUES {users};
INSERT INTO userInfo (uid, name, age, sex, headImageURL) VALUES {profiles};
INSERT INTO conversations (conversationId,type,businessId,latestSeq,createTime)
VALUES ({conversation},2,{group},0,NOW());
INSERT INTO groupInfo (groupId,masterUid,name,conversationId,createTime)
VALUES ({group},{sender},'OrderSmoke',{conversation},NOW());
INSERT INTO conversationUserStates (conversationId,uid,joinedSeq) VALUES {states};
INSERT INTO groupMembers (groupId,uid,joinTime) VALUES {members};
COMMIT;
"""
    subprocess.run(["mysql", "--protocol=tcp", "-h", os.getenv("MYSQL_HOST", "127.0.0.1"),
                    "-P", os.getenv("MYSQL_PORT", "3306"), "-u", os.getenv("IMM_DB_USER", "zorjen"),
                    os.getenv("IMM_DB", "chatServ")], input=sql, text=True, check=True,
                   env={**os.environ, "MYSQL_PWD": os.getenv("IMM_DB_PASSWORD", "root")})
    return list(zip(uids, names)), group, conversation, stamp


def login(stack, user, port):
    uid, name = user
    auth = request_chat_auth(name, "123456", os.getenv("GATE_URL", "http://127.0.0.1:18080"))
    client = ImmClient(uid, "127.0.0.1", port, auth_token=auth["chatToken"])
    stack.callback(client.close)
    client.login(init=False)
    lease = json.loads(run("redis-cli", "-h", os.getenv("IMM_REDIS_HOST", "127.0.0.1"),
                           "-p", os.getenv("IMM_REDIS_PORT", "6380"), "GET",
                           f"im:session:{uid}:{client.device_id}",
                           env={**os.environ, "REDISCLI_AUTH": os.getenv("IMM_REDIS_PASSWORD", "root")}))
    require(lease["gatewayId"] == f"gateway-{GATEWAYS.index(port) + 1}", f"wrong lease: {lease}")
    return client


def route_device():
    routes = json.loads(run("ip", "-j", "route", "get", "127.0.0.1"))
    require(len(routes) == 1 and "dev" in routes[0], f"cannot identify local route: {routes}")
    device = routes[0]["dev"]
    require(re.fullmatch(r"lo|loopback[0-9]*", device),
            f"unsupported localhost route device: {device}")
    return device


def check_qdisc(device):
    qdiscs = json.loads(tc("-j", "qdisc", "show", "dev", device))
    require(not any(qdisc["kind"] in ("clsact", "ingress") for qdisc in qdiscs),
            f"{device} already has ingress/egress tc configuration")


def mutate(stack, command, cleanup):
    signals = {signal.SIGINT, signal.SIGTERM}
    previous = signal.pthread_sigmask(signal.SIG_BLOCK, signals)

    def remove():
        old = signal.pthread_sigmask(signal.SIG_BLOCK, signals)
        try:
            run(*ADMIN, *cleanup)
        finally:
            signal.pthread_sigmask(signal.SIG_SETMASK, old)

    try:
        run(*ADMIN, *command)
        stack.callback(remove)
    finally:
        signal.pthread_sigmask(signal.SIG_SETMASK, previous)


def install_tc(stack, links, device):
    check_qdisc(device)
    # 只将两条目标 TCP 流重定向到临时 IFB，原网卡的 root qdisc 保持原样。
    delay_device = f"immord{os.getpid()}"
    mutate(stack, ["ip", "link", "add", delay_device, "type", "ifb"],
           ["ip", "link", "del", delay_device])
    run(*ADMIN, "ip", "link", "set", delay_device, "up")
    tc("qdisc", "add", "dev", delay_device, "root", "netem", "delay", "100ms")
    mutate(stack, ["tc", "qdisc", "add", "dev", device, "clsact"],
           ["tc", "qdisc", "del", "dev", device, "clsact"])

    for gateway, message in ((G2, M1), (G1, M2)):
        tc("filter", "add", "dev", device, "egress", "protocol", "ip", "prio", "1",
           "u32", "match", "ip", "src", "127.0.0.1/32",
           "match", "ip", "dst", "127.0.0.1/32", "match", "ip", "protocol", "6", "0xff",
           "match", "ip", "sport", str(message), "0xffff",
           "match", "ip", "dport", str(links[gateway, message]), "0xffff",
           "action", "mirred", "egress", "redirect", "dev", delay_device)
    return delay_device


def send_messages(sender, group, conversation, stamp, attempt):
    ids = [f"order_{stamp}_{attempt}_m{i}" for i in (1, 2)]
    frames = []
    for name in ids:
        # 两条同会话消息一次写入，由会话 ID 决定 Message 节点。
        packet = encode_envelope(Operation.OP_SEND_GROUP_TEXT, name,
                                 {"groupId": group, "conversationId": conversation, "data": name, "clientMessageId": name})
        frames.append(struct.pack("!I", len(packet)) + packet)
    sender.sock.sendall(b"".join(frames))

    responses = {}
    deadline = time.monotonic() + 5
    while len(responses) < 2:
        remaining = deadline - time.monotonic()
        require(remaining > 0, f"timed out waiting for responses: {responses}")
        kind, _, request_id, payload = sender.recv_packet(remaining)
        if kind == "response" and request_id in ids:
            require(payload.get("error") == 0, f"send failed: {payload}")
            responses[request_id] = payload["messageId"]
    return ids, responses


def receive_order(receiver, ids, responses, conversation):
    order = []
    deadline = time.monotonic() + 5
    while len(order) < 2:
        remaining = deadline - time.monotonic()
        require(remaining > 0, f"timed out waiting for pushes: {order}")
        kind, push_type, _, payload = receiver.recv_packet(remaining)
        name = payload.get("clientMessageId")
        if kind != "push" or push_type != PushType.PUSH_TYPE_TEXT_MESSAGE or name not in ids:
            continue
        require(name not in order and payload["messageId"] == responses[name] and
                payload["conversationId"] == conversation, f"unexpected push: {payload}")
        # 按 TCP 收包顺序追加，不按 messageId 或会话序号排序。
        order.append(name)
        receiver.ack(payload["messageId"])
    return [f"m{ids.index(name) + 1}" for name in order]


def verify_delay(device):
    qdiscs = json.loads(tc("-s", "-j", "qdisc", "show", "dev", device))
    netem = next(qdisc for qdisc in qdiscs if qdisc["kind"] == "netem")
    packets, drops = netem.get("packets", 0), netem.get("drops", 0)
    print(f"  netem: {packets} packets, {drops} drops", flush=True)
    require(packets > 0, "netem did not see traffic on the selected interface")


def verify_order(sender, receivers, links, group, conversation, stamp):
    print(f"{'Attempt':<10}{'user1@G1':<14}user2@G2", flush=True)
    for attempt in range(1, 11):
        ids, responses = send_messages(sender, group, conversation, stamp, attempt)
        first, second = [receive_order(receiver, ids, responses, conversation)
                         for receiver in receivers]
        require(connections() == links, "RPC connections changed during test")

        first_order = f"[{', '.join(first)}]"
        second_order = f"[{', '.join(second)}]"
        print(f"{attempt:<10}{first_order:<14}{second_order}", flush=True)
        require(first == second, f"group push order differs in attempt {attempt}")
    return responses[ids[0]], responses[ids[1]]


def main(stack):
    print("Checking four Gateway–Message RPC connections...", flush=True)
    links = wait_connections()
    device = route_device()
    check_qdisc(device)
    print("Logging in one sender and two receivers...", flush=True)
    users, group, conversation, stamp = create_fixture()
    sender, receiver_a, receiver_b = [login(stack, user, port)
                                     for user, port in zip(users, (G1, G1, G2))]
    require(connections() == links, "RPC connections changed during login")
    delay_device = install_tc(stack, links, device)
    print("Injecting 100 ms cross-delay...\n", flush=True)

    result = verify_order(sender, (receiver_a, receiver_b), links, group, conversation, stamp)
    print("\nDetails", flush=True)
    print(f"  last message IDs: m1={result[0]}, m2={result[1]}", flush=True)
    print(f"  route device: {device}; IFB: {delay_device}", flush=True)
    print(f"  M1:{M1} -> G2:{links[G2, M1]} (100 ms)", flush=True)
    print(f"  M2:{M2} -> G1:{links[G1, M2]} (100 ms)", flush=True)
    verify_delay(delay_device)
    print("\nGroup push order consistent in all 10 attempts.", flush=True)


def interrupted(signum, frame):
    raise SystemExit(128 + signum)


if __name__ == "__main__":
    signal.signal(signal.SIGTERM, interrupted)
    signal.signal(signal.SIGINT, interrupted)
    with ExitStack() as stack:
        main(stack)
