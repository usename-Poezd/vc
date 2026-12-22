"""Явная проверка инфраструктуры: создаёт временные объекты и удаляет их root-ключом."""

from contextlib import closing
from uuid import uuid4

from botocore.awsrequest import AWSRequest
from botocore.exceptions import ClientError
from botocore.httpsession import URLLib3Session

from init import AdminError, BUCKET, ENDPOINT, SERVICES, admin, s3


def denied(label, operation):
    try:
        result = operation()
    except (ClientError, AdminError) as error:
        if isinstance(error, ClientError):
            status = error.response["ResponseMetadata"]["HTTPStatusCode"]
            code = error.response["Error"]["Code"]
        else:
            status, code = error.status, error.code
        if status == 403 and code == "AccessDenied":
            return
        raise
    if isinstance(result, dict) and "Body" in result:
        result["Body"].close()
    raise AssertionError(f"Лишние права: {label}")


def multipart(client, key, pending):
    upload_id = client.create_multipart_upload(Bucket=BUCKET, Key=key)["UploadId"]
    pending.append((key, upload_id))
    part = client.upload_part(Bucket=BUCKET, Key=key, UploadId=upload_id, PartNumber=1, Body=b"part")
    listed = client.list_parts(Bucket=BUCKET, Key=key, UploadId=upload_id)["Parts"]
    assert [item["PartNumber"] for item in listed] == [1], "Не виден загруженный multipart part"
    client.complete_multipart_upload(
        Bucket=BUCKET,
        Key=key,
        UploadId=upload_id,
        MultipartUpload={"Parts": [{"PartNumber": 1, "ETag": part["ETag"]}]},
    )
    pending.remove((key, upload_id))
    upload_id = client.create_multipart_upload(Bucket=BUCKET, Key=key)["UploadId"]
    pending.append((key, upload_id))
    client.abort_multipart_upload(Bucket=BUCKET, Key=key, UploadId=upload_id)
    pending.remove((key, upload_id))


def check_permissions():
    root = s3()
    meeting = f"storage-check-{uuid4().hex}"
    paths = {
        "audio": "raw/audio.ogg",
        "video": "raw/screen.ivf",
        "manifest": "manifest.json",
        "final": "recording.webm",
        "transcript": "transcripts/1.json",
        "report": "reports/1.json",
    }
    keys = {kind: f"{meeting}/{path}" for kind, path in paths.items()}
    payload = b"storage-permission-check"
    readable = {
        "recorder": set(),
        "media": {"audio", "video", "manifest"},
        "asr": {"audio", "manifest"},
        "ai": {"transcript"},
        "api": {"final", "transcript", "report"},
    }
    writable = {
        "recorder": {"audio", "video", "manifest"},
        "media": {"final"},
        "asr": {"transcript"},
        "ai": {"report"},
        "api": set(),
    }
    multipart_writable = {
        "recorder": {"audio", "video"},
        "media": {"final"},
        "asr": {"transcript"},
        "ai": {"report"},
        "api": set(),
    }
    cases = [(kind, key) for kind, key in keys.items()]
    cases.extend((
        ("transcript", f"{meeting}/transcripts/2.json"),
        ("report", f"{meeting}/reports/2.json"),
        ("transcript", f"{meeting}/transcripts/manifest.json"),
        ("report", f"{meeting}/reports/manifest.json"),
        ("video", f"{meeting}/raw/manifest.json"),
        ("video", f"{meeting}/raw/recording.webm"),
    ))
    # В IAM «*» пересекает «/»: вложенные префиксы не должны объединять роли.
    for path in (
        "raw/transcripts/1.json",
        "raw/reports/1.json",
        "transcripts/raw/audio.ogg",
        "reports/raw/audio.ogg",
        "transcripts/reports/1.json",
        "reports/transcripts/1.json",
        "transcripts/nested/manifest.json",
        "reports/nested/recording.webm",
        "other/transcripts/1.json",
        "other/reports/1.json",
        "transcripts/recording.webm",
        "reports/recording.webm",
        "transcripts/audio.ogg",
        "reports/audio.ogg",
        "transcripts/1.json.bak",
        "reports/1.json.bak",
    ):
        cases.append(("forbidden", f"{meeting}/{path}"))
    # Эти имена встреч валидны; проверки не должны затрагивать существующие объекты.
    revision = uuid4().int
    for reserved in ("raw", "transcripts", "reports"):
        for kind, path in paths.items():
            parent, separator, filename = path.rpartition("/")
            if not separator:
                # Имена корневых manifest.json / recording.webm фиксированы.
                continue
            filename = f"{revision}.json" if kind in ("transcript", "report") else f"{meeting}-{filename}"
            cases.append((kind, f"{reserved}/{parent}/{filename}"))
    pending = []
    outside = f"storage-check-{uuid4().hex}"
    root.create_bucket(Bucket=outside)
    try:
        for key in keys.values():
            root.put_object(Bucket=outside, Key=key, Body=payload)
        for _, key in cases:
            root.put_object(Bucket=BUCKET, Key=key, Body=payload)

        for service in SERVICES:
            client = s3(service)
            for kind, key in cases:
                if kind in readable[service]:
                    with closing(client.get_object(Bucket=BUCKET, Key=key)["Body"]) as body:
                        assert body.read() == payload, f"Повреждены данные: {service}/{key}"
                    client.head_object(Bucket=BUCKET, Key=key)
                else:
                    denied(f"{service}: GetObject {key}", lambda: client.get_object(Bucket=BUCKET, Key=key))
                if kind in writable[service]:
                    client.put_object(Bucket=BUCKET, Key=key, Body=payload)
                else:
                    denied(f"{service}: PutObject {key}", lambda: client.put_object(Bucket=BUCKET, Key=key, Body=payload))
                denied(f"{service}: DeleteObject {key}", lambda: client.delete_object(Bucket=BUCKET, Key=key))
            denied(f"{service}: ListBucket", lambda: client.list_objects_v2(Bucket=BUCKET, Prefix=f"{meeting}/"))
            denied(f"{service}: ListMultipartUploads", lambda: client.list_multipart_uploads(Bucket=BUCKET))
            denied(f"{service}: admin", lambda: admin("GET", "list-users", service=service))
            for kind, key in keys.items():
                denied(
                    f"{service}: GetObject в чужом бакете ({kind})",
                    lambda: client.get_object(Bucket=outside, Key=key),
                )
                denied(
                    f"{service}: PutObject в чужом бакете ({kind})",
                    lambda: client.put_object(Bucket=outside, Key=key, Body=payload),
                )

            for kind in multipart_writable[service]:
                multipart(client, keys[kind], pending)
                root.put_object(Bucket=BUCKET, Key=keys[kind], Body=payload)
            for kind, key in cases:
                if kind in writable[service]:
                    continue
                # Даже при ошибочном разрешении upload будет удалён в finally.
                def start_forbidden_upload():
                    result = client.create_multipart_upload(Bucket=BUCKET, Key=key)
                    pending.append((key, result["UploadId"]))
                    return result

                denied(f"{service}: MultipartUpload {key}", start_forbidden_upload)

        for kind, key in keys.items():
            upload_id = root.create_multipart_upload(Bucket=BUCKET, Key=key)["UploadId"]
            pending.append((key, upload_id))
            for service in SERVICES:
                if kind in multipart_writable[service]:
                    continue
                client = s3(service)
                denied(
                    f"{service}: ListParts {kind}",
                    lambda: client.list_parts(Bucket=BUCKET, Key=key, UploadId=upload_id),
                )

                def abort_forbidden_upload():
                    result = client.abort_multipart_upload(Bucket=BUCKET, Key=key, UploadId=upload_id)
                    pending.remove((key, upload_id))
                    return result

                denied(f"{service}: AbortMultipartUpload {kind}", abort_forbidden_upload)

        with closing(URLLib3Session(timeout=10)) as transport:
            for service, kind in (
                ("api", "final"), ("api", "transcript"), ("api", "report"), ("ai", "transcript"),
            ):
                signed_url = s3(service).generate_presigned_url(
                    "get_object", Params={"Bucket": BUCKET, "Key": keys[kind]}, ExpiresIn=60,
                )
                response = transport.send(AWSRequest(
                    method="GET", url=signed_url, headers={"Range": "bytes=0-2"},
                ).prepare())
                assert response.status_code == 206 and response.content == payload[:3], (
                    f"Presigned GET/Range не работает: {service}/{kind}"
                )
            for service, kind in (("asr", "transcript"), ("ai", "report")):
                signed_url = s3(service).generate_presigned_url(
                    "put_object", Params={"Bucket": BUCKET, "Key": keys[kind]}, ExpiresIn=60,
                )
                response = transport.send(AWSRequest(method="PUT", url=signed_url, data=payload).prepare())
                assert response.status_code == 200, f"Presigned PUT не работает: {service}/{kind}"
            for service, operation, kind in (
                ("asr", "get_object", "transcript"),
                ("ai", "get_object", "report"),
                ("api", "get_object", "audio"),
                ("api", "get_object", "manifest"),
                ("asr", "put_object", "report"),
                ("ai", "put_object", "transcript"),
                ("api", "put_object", "transcript"),
                ("api", "put_object", "report"),
            ):
                signed_url = s3(service).generate_presigned_url(
                    operation, Params={"Bucket": BUCKET, "Key": keys[kind]}, ExpiresIn=60,
                )
                method = "GET" if operation == "get_object" else "PUT"
                response = transport.send(AWSRequest(
                    method=method, url=signed_url, data=payload if method == "PUT" else None,
                ).prepare())
                assert response.status_code == 403, f"Лишние права presigned: {service}/{operation}/{kind}"
            for kind in ("final", "transcript", "report"):
                for method in ("GET", "HEAD", "PUT"):
                    response = transport.send(AWSRequest(
                        method=method,
                        url=f"{ENDPOINT}/{BUCKET}/{keys[kind]}",
                        data=payload if method == "PUT" else None,
                    ).prepare())
                    assert response.status_code == 403, f"Объект доступен без credentials: {method}/{kind}"
    finally:
        for key, upload_id in pending:
            root.abort_multipart_upload(Bucket=BUCKET, Key=key, UploadId=upload_id)
        for _, key in cases:
            root.delete_object(Bucket=BUCKET, Key=key)
        for key in keys.values():
            root.delete_object(Bucket=outside, Key=key)
        root.delete_bucket(Bucket=outside)
    print("RustFS: пять ролей, ревизии, коллизии префиксов, multipart, запреты admin/delete/list, presigned Range/PUT и приватность проверены.")
