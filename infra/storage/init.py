"""Инфраструктурный bootstrap RustFS 1.0.0; без MinIO CLI и загрузок при старте."""

import argparse
from contextlib import closing
import json
import os
from pathlib import Path
from urllib.parse import urlencode
from xml.etree import ElementTree

from botocore.auth import S3SigV4Auth
from botocore.awsrequest import AWSRequest
from botocore.config import Config
from botocore.credentials import Credentials
from botocore.exceptions import ClientError
from botocore.httpsession import URLLib3Session
from botocore.session import get_session

ENDPOINT = "http://rustfs:9000"
REGION = "us-east-1"
BUCKET = "recordings"
ROOT_ACCESS_KEY = "storage-root"
# Роль в контракте → S3 Access Key ID (RustFS требует не менее трёх символов).
SERVICES = {
    "recorder": "recorder",
    "media": "media",
    "asr": "asr",
    "ai": "ai-orchestrator",
    "api": "api",
}
POLICIES = Path(__file__).parent / "policies"


def credentials(service=None):
    if service is None:
        return Credentials(ROOT_ACCESS_KEY, os.environ["RUSTFS_SECRET_KEY"])
    return Credentials(SERVICES[service], os.environ[f"S3_{service.upper()}_SECRET_ACCESS_KEY"])


def s3(service=None):
    identity = credentials(service)
    return get_session().create_client(
        "s3",
        endpoint_url=ENDPOINT,
        region_name=REGION,
        aws_access_key_id=identity.access_key,
        aws_secret_access_key=identity.secret_key,
        config=Config(
            signature_version="s3v4",
            s3={"addressing_style": "path"},
            connect_timeout=3,
            read_timeout=10,
            retries={"total_max_attempts": 1},
            request_checksum_calculation="when_required",
            response_checksum_validation="when_required",
        ),
    )


def admin(method, route, *, query=None, body=None, service=None):
    # Нативный /rustfs/admin/v3 принимает JSON, в отличие от зашифрованного
    # совместимого /minio/admin/v3. Подпись — стандартная SigV4, service=s3.
    url = f"{ENDPOINT}/rustfs/admin/v3/{route}"
    if query:
        url += "?" + urlencode(query)
    request = AWSRequest(
        method=method,
        url=url,
        data=json.dumps(body).encode() if body is not None else b"",
        headers={"Content-Type": "application/json"},
    )
    S3SigV4Auth(credentials(service), "s3", REGION).add_auth(request)
    with closing(URLLib3Session(timeout=10)) as transport:
        response = transport.send(request.prepare())
        if not 200 <= response.status_code < 300:
            # Не выводим тело запроса/ответа: API управления работает с секретами.
            raise AdminError(route, response.status_code, response.content)
        return response.content


class AdminError(RuntimeError):
    def __init__(self, route, status, content):
        self.status = status
        self.code = "UnknownError"
        try:
            self.code = ElementTree.fromstring(content).findtext("Code") or self.code
        except ElementTree.ParseError:
            pass
        super().__init__(f"RustFS admin {route}: HTTP {status}, {self.code}")


def initialize():
    client = s3()
    try:
        client.head_bucket(Bucket=BUCKET)
    except ClientError as error:
        if error.response["ResponseMetadata"]["HTTPStatusCode"] != 404:
            raise
        client.create_bucket(Bucket=BUCKET)

    # Доступ задаётся только через IAM. Не переписываем чужую bucket policy.
    try:
        client.get_bucket_policy(Bucket=BUCKET)
    except ClientError as error:
        if error.response["Error"]["Code"] != "NoSuchBucketPolicy":
            raise
    else:
        raise RuntimeError("У recordings уже есть bucket policy. Проверьте том и права доступа.")

    for service, access_key in SERVICES.items():
        policy_name = f"recordings-{service}"
        policy = json.loads((POLICIES / f"{service}.json").read_text())
        admin("PUT", "add-canned-policy", query={"name": policy_name}, body=policy)
        # В RustFS AddOrUpdateUserReq обновляет также секрет существующего
        # обычного IAM-пользователя; .env остаётся источником credentials.
        admin(
            "PUT",
            "add-user",
            query={"accessKey": access_key},
            body={"secretKey": credentials(service).secret_key, "status": "enabled"},
        )
        # Именно замена, а не attach: старые прямые grants не накапливаются.
        admin(
            "PUT",
            "set-user-or-group-policy",
            query={"policyName": policy_name, "userOrGroup": access_key, "isGroup": "false"},
        )
    print("RustFS: приватный recordings и пять сервисных политик готовы.")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", nargs="?", choices=("init", "check"), default="init")
    args = parser.parse_args()
    if args.command == "check":
        from check import check_permissions

        check_permissions()
    else:
        initialize()


if __name__ == "__main__":
    main()
