"""Проверяет Recorder на временных объектах; удаляет их root-ключом."""

from contextlib import closing
from uuid import uuid4

from botocore.awsrequest import AWSRequest
from botocore.exceptions import ClientError
from botocore.httpsession import URLLib3Session

from init import AdminError, BUCKET, ENDPOINT, admin, s3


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
    client = s3("recorder")
    meeting = f"storage-check-{uuid4().hex}"
    payload = b"storage-permission-check"
    paths = {
        "audio": "raw/audio.ogg",
        "video": "raw/screen.ivf",
        "manifest": "manifest.json",
        "final": "recording.webm",
        "transcript": "transcripts/1.json",
        "report": "reports/1.json",
    }
    base_keys = [f"{meeting}/{path}" for path in paths.values()]
    writable = [
        f"{meeting}/raw/audio.ogg",
        f"{meeting}/raw/screen.ivf",
        f"{meeting}/raw/manifest.json",
        f"{meeting}/raw/recording.webm",
        f"{meeting}/manifest.json",
    ]
    forbidden = [
        f"{meeting}/recording.webm",
        f"{meeting}/transcripts/1.json",
        f"{meeting}/reports/1.json",
        f"{meeting}/transcripts/2.json",
        f"{meeting}/reports/2.json",
        f"{meeting}/transcripts/manifest.json",
        f"{meeting}/reports/manifest.json",
    ]
    # IAM '*' пересекает '/'. Сохраняем проверки коллизий исходного
    # контракта, не предполагая запрета любого вложенного manifest.json.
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
        forbidden.append(f"{meeting}/{path}")
    # Эти имена встреч валидны; UUID исключает чужие объекты.
    revision = uuid4().int
    for reserved in ("raw", "transcripts", "reports"):
        for kind, path in paths.items():
            parent, separator, filename = path.rpartition("/")
            if not separator:
                continue
            filename = f"{revision}.json" if kind in ("transcript", "report") else f"{meeting}-{filename}"
            key = f"{reserved}/{parent}/{filename}"
            if kind in ("audio", "video"):
                writable.append(key)
            else:
                forbidden.append(key)
    keys = writable + forbidden
    raw_keys = [key for key in writable if key.split("/")[1] == "raw"]
    pending = []
    outside = f"storage-check-{uuid4().hex}"
    root.create_bucket(Bucket=outside)
    try:
        for key in base_keys:
            root.put_object(Bucket=outside, Key=key, Body=payload)
        for key in keys:
            root.put_object(Bucket=BUCKET, Key=key, Body=payload)
            denied(f"GetObject {key}", lambda: client.get_object(Bucket=BUCKET, Key=key))
            denied(f"DeleteObject {key}", lambda: client.delete_object(Bucket=BUCKET, Key=key))
            if key in writable:
                client.put_object(Bucket=BUCKET, Key=key, Body=payload)
                with closing(root.get_object(Bucket=BUCKET, Key=key)["Body"]) as body:
                    assert body.read() == payload, f"Повреждены данные: {key}"
            else:
                denied(f"PutObject {key}", lambda: client.put_object(Bucket=BUCKET, Key=key, Body=payload))

                def start_forbidden_upload():
                    result = client.create_multipart_upload(Bucket=BUCKET, Key=key)
                    pending.append((key, result["UploadId"]))
                    return result

                denied(f"MultipartUpload {key}", start_forbidden_upload)

        denied("ListBucket", lambda: client.list_objects_v2(Bucket=BUCKET, Prefix=f"{meeting}/"))
        denied("ListMultipartUploads", lambda: client.list_multipart_uploads(Bucket=BUCKET))
        denied("admin", lambda: admin("GET", "list-users", service="recorder"))
        for key in base_keys:
            denied("GetObject в чужом бакете", lambda: client.get_object(Bucket=outside, Key=key))
            denied("PutObject в чужом бакете", lambda: client.put_object(Bucket=outside, Key=key, Body=payload))

        for key in raw_keys:
            multipart(client, key, pending)
            with closing(root.get_object(Bucket=BUCKET, Key=key)["Body"]) as body:
                assert body.read() == b"part", f"Повреждён multipart: {key}"
            root.put_object(Bucket=BUCKET, Key=key, Body=payload)
        for key in [f"{meeting}/manifest.json", *forbidden]:
            upload_id = root.create_multipart_upload(Bucket=BUCKET, Key=key)["UploadId"]
            pending.append((key, upload_id))
            denied("ListParts вне raw", lambda: client.list_parts(Bucket=BUCKET, Key=key, UploadId=upload_id))

            def abort_forbidden_upload():
                result = client.abort_multipart_upload(Bucket=BUCKET, Key=key, UploadId=upload_id)
                pending.remove((key, upload_id))
                return result

            denied("AbortMultipartUpload вне raw", abort_forbidden_upload)

        with closing(URLLib3Session(timeout=10)) as transport:
            for key in keys:
                signed_url = client.generate_presigned_url(
                    "put_object", Params={"Bucket": BUCKET, "Key": key}, ExpiresIn=60,
                )
                response = transport.send(AWSRequest(method="PUT", url=signed_url, data=payload).prepare())
                expected = 200 if key in writable else 403
                assert response.status_code == expected, f"Неверные права presigned PUT: {key}"
                signed_url = client.generate_presigned_url(
                    "get_object", Params={"Bucket": BUCKET, "Key": key}, ExpiresIn=60,
                )
                response = transport.send(AWSRequest(method="GET", url=signed_url).prepare())
                assert response.status_code == 403, f"Лишние права presigned GET: {key}"
                for method in ("GET", "HEAD", "PUT"):
                    response = transport.send(AWSRequest(
                        method=method,
                        url=f"{ENDPOINT}/{BUCKET}/{key}",
                        data=payload if method == "PUT" else None,
                    ).prepare())
                    assert response.status_code == 403, f"Объект доступен без credentials: {method}/{key}"
    finally:
        for key, upload_id in pending:
            root.abort_multipart_upload(Bucket=BUCKET, Key=key, UploadId=upload_id)
        for key in keys:
            root.delete_object(Bucket=BUCKET, Key=key)
        for key in base_keys:
            root.delete_object(Bucket=outside, Key=key)
        root.delete_bucket(Bucket=outside)
    print("RustFS: Recorder write-only, коллизии префиксов, multipart, запреты admin/delete/list, presigned PUT и приватность проверены.")
