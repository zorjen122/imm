import hashlib
import os
from pathlib import Path
import subprocess
import time

from imm_tcp_client import Operation, PushType, ImmClient, request_chat_auth, require


def main():
    gate_url = os.environ["GATE_URL"]
    text_payload = os.environ["TEXT_PAYLOAD"]
    online_payload = os.environ["ONLINE_PAYLOAD"]
    upload_path = Path(os.environ["UPLOAD_PATH"])
    upload_file_id = os.environ["UPLOAD_FILE_ID"]
    upload_dst = Path(os.environ["UPLOAD_DST"])
    upload_data = upload_path.read_bytes()

    subprocess.run(
        ["redis-cli", "-e", "-h", os.environ["IMM_REDIS_HOST"], "-p", os.environ["IMM_REDIS_PORT"],
         "DEL", "im:user:1001", "im:user:1002"],
        check=True, timeout=3, stdout=subprocess.DEVNULL,
        env={**os.environ, "REDISCLI_AUTH": os.environ["IMM_REDIS_PASSWORD"]},
    )

    auth_a = request_chat_auth("zorjen", "123456", gate_url)
    auth_b = request_chat_auth("alice", "123456", gate_url)
    gateway_host = auth_a.get("ip")
    gateway_port = auth_a.get("port")
    require(isinstance(gateway_host, str) and gateway_host and str(gateway_port).isdigit()
            and 0 < int(gateway_port) <= 65535, f"invalid Gateway endpoint: {auth_a}")
    print(f"state route ok: {gateway_host}:{gateway_port}")

    clients = []
    try:
        a = ImmClient(1001, gateway_host, int(gateway_port), auth_token=auth_a["chatToken"])
        clients.append(a)
        b = ImmClient(1002, gateway_host, int(gateway_port), auth_token=auth_b["chatToken"])
        clients.append(b)
        a.login(init=False)
        b.login(init=False)

        friends = a.request(Operation.OP_PULL_FRIEND_LIST, {})
        conversation_id = next(item["conversationId"] for item in friends.get("friendList", [])
                               if item["uid"] == 1002)
        require(friends.get("error") == 0 and conversation_id > 0, friends)

        accepted = a.request(Operation.OP_SEND_TEXT, {
            "to": 1002,
            "conversationId": conversation_id,
            "data": text_payload,
            "clientMessageId": f"smoke-text-{upload_file_id}",
        })
        require(accepted.get("error") == 0, accepted)
        pushed = b.expect_push(PushType.PUSH_TYPE_TEXT_MESSAGE,
                               lambda item: item.get("clientMessageId") == f"smoke-text-{upload_file_id}")
        b.ack(pushed["messageId"], conversation_id=pushed["conversationId"],
              conversation_seq=pushed["conversationSeq"])

        upload = a.request(Operation.OP_UPLOAD_FILE, {
            "file": {
                "fileId": upload_file_id,
                "fileName": upload_path.name,
                "fileType": "text/plain",
                "fileSize": len(upload_data),
                "sha256": hashlib.sha256(upload_data).hexdigest(),
            },
            "data": upload_data,
            "fileOffset": 0,
            "fileComplete": True,
        })
        require(upload.get("error") == 0 and upload.get("fileComplete"), upload)

        online = a.request(Operation.OP_SEND_TEXT, {
            "to": 1002,
            "conversationId": conversation_id,
            "data": online_payload,
            "clientMessageId": f"smoke-online-{upload_file_id}",
        })
        require(online.get("error") == 0, online)
        b.expect_push(PushType.PUSH_TYPE_TEXT_MESSAGE,
                      lambda item: item.get("clientMessageId") == f"smoke-online-{upload_file_id}")

        query = f"SELECT COUNT(*) FROM messages WHERE content = 0x{text_payload.encode().hex()};"
        for _ in range(10):
            result = subprocess.run(
                ["mysql", "--protocol=tcp", "-h", os.environ["MYSQL_HOST"], "-P", os.environ["MYSQL_PORT"],
                 "-u", os.environ["IMM_DB_USER"],
                 "-N", "-B", os.environ["IMM_DB"], "-e", query],
                check=True, capture_output=True, text=True,
                env={**os.environ, "MYSQL_PWD": os.environ["IMM_DB_PASSWORD"]},
            )
            if result.stdout.strip() == "1":
                print("chat text ok")
                break
            time.sleep(1)
        else:
            raise AssertionError("chat text message was not persisted exactly once")

        for _ in range(10):
            if upload_dst.is_file() and upload_dst.read_bytes() == upload_data:
                print("file upload ok")
                break
            time.sleep(1)
        else:
            raise AssertionError(f"file upload did not create expected file: {upload_dst}")

        print("smoke ok")
    finally:
        for client in clients:
            client.quit(wait_response=True)
        upload_dst.unlink(missing_ok=True)


if __name__ == "__main__":
    main()
