# Run the reader on AWS Lambda

> **In short**
>
> - **Experimental.** This recipe was tried by hand, with imitations of the login and the
>   embedding service. Test it with your own before you rely on it.
> - You get an MCP reader behind a Lambda Function URL. It runs only while somebody
>   searches.
> - The writer does not run on Lambda. Keep it as a
>   [scheduled job](deployment.md#scheduling) elsewhere.

## What you need

- An AWS account, and an identity that may push images, create the function and its URL,
  and pass the execution role.
- A private S3 bucket with SSE-S3 encryption, and a [namespace](architecture.md#terms)
  that is already published in it.
- A login service (OIDC), and a published [directory](http-users.md) that knows its users.
- An embeddings endpoint, the same model that the writer uses.
- Clients that can sign requests for AWS ([step 7](#7-connect-a-client)).

The example uses one region, `eu-central-1`, for everything. Set your AWS CLI to it. Use
images for Linux x86-64 from one release; the example names `0.2.0`. Pin them by digest
before you deploy.

Replace `ACCOUNT_ID`, `KEY_ID`, the bucket, the prefix, the namespace and the service URLs
in every block below.

## 1. Write the reader's configuration

Save this as `reader.toml` in an empty directory, the build context of the image:

```toml
[namespace]
name = "lambda-reader"
[storage]
uri = "s3://example-bucket/fyrr"
region = "eu-central-1"
[embedding]
endpoint = "https://embeddings.example.com/v1"
model = "BAAI/bge-m3"
dimensions = 1024
api_key = { env = "FYRR_EMBEDDING_API_KEY" }
reader_live = true
[embedding.spend]
limit_microusd = 1000000
max_call_microusd = 1000
[identity]
hashing_key = { env = "FYRR_IDENTITY_KEY" }
[identity.oidc]
issuer = "https://issuer.example.com"
audience = "fyrr"
jwks_url = "https://issuer.example.com/jwks"
[reader]
mirror_path = "/tmp/fyrr-mirror"
mirror_max_bytes = 402653184
memory_max_bytes = "832MiB"
concurrency = 1
max_response_bytes = 1048576
[reader.http]
listen = "127.0.0.1:8081"
public_url = "FUNCTION_URL"
```

- Leave `FUNCTION_URL` as it is. The start script replaces it.
- Choose spend limits for your own load. They apply to each Lambda environment separately.
- The model and the search settings are recorded in the namespace, and they win over
  this file. The file adds the endpoint, its key and the limits.
- A namespace with a [reranker](tuning.md#namespacererank) also needs `[namespace.rerank]`
  here, and its key in step 2 and in the start script. Without the table, the reader fails
  with `incompatible_index`.
- A reader needs no `[identity.directory]`. It uses the directory that the writer
  published last.

## 2. Store the secrets

Create a SecureString parameter named `/fyrr/lambda-reader` in the AWS Systems Manager
Parameter Store. Its value is JSON with two keys:

| Key | Value |
| --- | --- |
| `FYRR_IDENTITY_KEY` | The namespace's `identity.hashing_key`, the same as the writer's |
| `FYRR_EMBEDDING_API_KEY` | The key of the embeddings endpoint |

Create it in a way that leaves no trace in your shell history or logs, and keep files with
secrets out of the build context.

The function reads the parameter at each cold start. After you change a secret, replace
the running environments, for example by updating the function's configuration.

## 3. Build the image

1. Save this as `bootstrap.py`. It fetches the secrets with the function's own role,
   completes the configuration and starts the reader:

   ```python
   #!/usr/local/bin/python3
   import datetime
   import hashlib
   import hmac
   import json
   import os
   from pathlib import Path
   import urllib.request

   region = os.environ["AWS_REGION"]
   host = f"ssm.{region}.amazonaws.com"
   body = json.dumps({"Name": os.environ["FYRR_SECRET_PARAMETER"],
                      "WithDecryption": True}).encode()
   now = datetime.datetime.now(datetime.timezone.utc)
   date = now.strftime("%Y%m%d")
   stamp = now.strftime("%Y%m%dT%H%M%SZ")
   headers = {
       "content-type": "application/x-amz-json-1.1",
       "host": host,
       "x-amz-date": stamp,
       "x-amz-security-token": os.environ["AWS_SESSION_TOKEN"],
       "x-amz-target": "AmazonSSM.GetParameter",
   }
   names = ";".join(sorted(headers))
   canonical_headers = "".join(f"{key}:{headers[key]}\n" for key in sorted(headers))
   canonical = f"POST\n/\n\n{canonical_headers}\n{names}\n{hashlib.sha256(body).hexdigest()}"
   scope = f"{date}/{region}/ssm/aws4_request"
   to_sign = f"AWS4-HMAC-SHA256\n{stamp}\n{scope}\n{hashlib.sha256(canonical.encode()).hexdigest()}"
   key = ("AWS4" + os.environ["AWS_SECRET_ACCESS_KEY"]).encode()
   for part in (date, region, "ssm", "aws4_request"):
       key = hmac.new(key, part.encode(), hashlib.sha256).digest()
   signature = hmac.new(key, to_sign.encode(), hashlib.sha256).hexdigest()
   headers["authorization"] = (
       f"AWS4-HMAC-SHA256 Credential={os.environ['AWS_ACCESS_KEY_ID']}/{scope}, "
       f"SignedHeaders={names}, Signature={signature}"
   )
   request = urllib.request.Request(f"https://{host}", body, headers)
   with urllib.request.urlopen(request, timeout=10) as response:
       secret = json.loads(json.load(response)["Parameter"]["Value"])
   for name in ("FYRR_IDENTITY_KEY", "FYRR_EMBEDDING_API_KEY"):
       os.environ[name] = secret[name]
   os.environ["HOME"] = "/tmp"
   os.environ["XDG_CACHE_HOME"] = "/tmp/cache"
   config = Path("/app/reader.toml").read_text().replace(
       '"FUNCTION_URL"', json.dumps(os.environ["FYRR_PUBLIC_URL"].rstrip("/") + "/mcp")
   )
   with open("/tmp/fyrr.toml", "w", opener=lambda path, flags: os.open(path, flags, 0o600)) as output:
       output.write(config)
   os.execv("/usr/local/bin/fyrr", ["fyrr", "--config", "/tmp/fyrr.toml", "reader", "serve"])
   ```

2. Save this as `Dockerfile`. It adds the AWS Lambda Web Adapter, which turns Lambda
   events into HTTP requests. Python comes from the full image and only runs the script:

   ```dockerfile
   FROM ghcr.io/fyrr-ai/fyrr:0.2.0 AS runtime
   USER root
   RUN mkdir -p /runtime/bin /runtime/lib && \
       cp /usr/local/bin/python3.13 /runtime/bin/python3 && \
       cp /usr/local/lib/libpython3.13.so.1.0 /runtime/lib/ && \
       cp -a /usr/local/lib/python3.13 /runtime/lib/ && \
       rm -rf /runtime/lib/python3.13/site-packages
   FROM public.ecr.aws/awsguru/aws-lambda-adapter:0.9.1@sha256:46d6625e68cbbdd2efab4a20245977664513f13ffef47915b000d431adcea0b4 AS adapter
   FROM ghcr.io/fyrr-ai/fyrr-reader:0.2.0
   COPY --from=runtime /runtime /usr/local
   COPY --from=runtime /usr/lib/x86_64-linux-gnu/libssl.so.3 /usr/lib/x86_64-linux-gnu/libcrypto.so.3 /usr/lib/x86_64-linux-gnu/libz.so.1 /usr/lib/x86_64-linux-gnu/
   COPY --from=adapter /lambda-adapter /opt/extensions/lambda-adapter
   COPY reader.toml /app/reader.toml
   COPY --chmod=755 bootstrap.py /app/bootstrap.py
   ENV AWS_LWA_PORT=8081 AWS_LWA_READINESS_CHECK_PATH=/readyz \
       AWS_LWA_ASYNC_INIT=true AWS_LWA_INVOKE_MODE=buffered \
       AWS_LWA_AUTHORIZATION_SOURCE=x-fyrr-authorization \
       PYTHONDONTWRITEBYTECODE=1 LD_LIBRARY_PATH=/usr/local/lib
   USER 65532:65532
   WORKDIR /tmp
   ENTRYPOINT ["/app/bootstrap.py"]
   CMD []
   ```

3. Build it for `linux/amd64` alone, not for several platforms, and push it to ECR in the
   function's region.
4. Give the ECR repository this policy, so that Lambda can fetch the image:

   ```json
   {
     "Version": "2012-10-17",
     "Statement": [{
       "Effect": "Allow",
       "Principal": {"Service": "lambda.amazonaws.com"},
       "Action": ["ecr:BatchGetImage", "ecr:GetDownloadUrlForLayer"],
       "Condition": {"ArnLike": {
         "aws:sourceArn": "arn:aws:lambda:eu-central-1:ACCOUNT_ID:function:fyrr-reader"
       }}
     }]
   }
   ```

## 4. Create the role and the log group

1. Create `/aws/lambda/fyrr-reader` in CloudWatch Logs with the retention you want.
2. Create the execution role with this trust policy:

   ```json
   {
     "Version": "2012-10-17",
     "Statement": [{
       "Effect": "Allow",
       "Principal": {"Service": "lambda.amazonaws.com"},
       "Action": "sts:AssumeRole"
     }]
   }
   ```

3. Attach this policy to it. `KEY_ID` is the KMS key that encrypts the parameter. For
   the default key of AWS, `aws kms describe-key --key-id alias/aws/ssm` shows it:

   ```json
   {
     "Version": "2012-10-17",
     "Statement": [
       {
         "Effect": "Allow", "Action": "s3:GetObject",
         "Resource": "arn:aws:s3:::example-bucket/fyrr/namespaces/lambda-reader/*"
       },
       {
         "Effect": "Allow", "Action": "s3:ListBucket",
         "Resource": "arn:aws:s3:::example-bucket",
         "Condition": {"StringLike": {"s3:prefix": ["fyrr/namespaces/lambda-reader", "fyrr/namespaces/lambda-reader/*"]}}
       },
       {
         "Effect": "Allow", "Action": "ssm:GetParameter",
         "Resource": "arn:aws:ssm:eu-central-1:ACCOUNT_ID:parameter/fyrr/lambda-reader"
       },
       {
         "Effect": "Allow", "Action": "kms:Decrypt",
         "Resource": "arn:aws:kms:eu-central-1:ACCOUNT_ID:key/KEY_ID",
         "Condition": {"StringEquals": {
           "kms:ViaService": "ssm.eu-central-1.amazonaws.com",
           "kms:EncryptionContext:PARAMETER_ARN": "arn:aws:ssm:eu-central-1:ACCOUNT_ID:parameter/fyrr/lambda-reader"
         }}
       },
       {
         "Effect": "Allow", "Action": ["logs:CreateLogStream", "logs:PutLogEvents"],
         "Resource": "arn:aws:logs:eu-central-1:ACCOUNT_ID:log-group:/aws/lambda/fyrr-reader:log-stream:*"
       }
     ]
   }
   ```

- A customer-managed key must also allow decryption in its own key policy.
- `s3:GetObject` covers every read of an object, and `s3:ListBucket` the listings ([AWS S3
  permission
  mapping](https://docs.aws.amazon.com/AmazonS3/latest/userguide/using-with-s3-policy-actions.html)).
  The reader never writes to S3.
- For a bucket with SSE-KMS, also allow `kms:Decrypt` on the bucket's key.

## 5. Create the function

Create a function named `fyrr-reader` from the image, with the role and these settings:

| Setting | Value |
| --- | --- |
| Architecture | `x86_64` |
| Memory | 1024 MB (1 GiB) |
| Timeout | 60 seconds |
| Ephemeral storage | 512 MiB |
| `FYRR_SECRET_PARAMETER` | `/fyrr/lambda-reader` |
| `FYRR_PUBLIC_URL` | Initially `https://placeholder.example.com/` |

The last two are environment variables. Lambda sets `AWS_REGION` and the credentials of
the role itself.

## 6. Create the URL

1. Create the URL and limit the concurrency:

   ```sh
   aws lambda create-function-url-config --function-name fyrr-reader --auth-type AWS_IAM --invoke-mode BUFFERED
   aws lambda put-function-concurrency --function-name fyrr-reader --reserved-concurrent-executions 2
   ```

2. Set `FYRR_PUBLIC_URL` to the URL that the first command returns. Keep the other
   environment variables.
3. Wait until the update of the configuration has finished, and only then send a request.
   The reader refuses requests whose `Host` does not match this URL.

## 7. Connect a client

A client needs two proofs, one for AWS and one for fyrr:

| For | What the client sends |
| --- | --- |
| AWS | A SigV4 signature for the service `lambda`. Its identity needs `lambda:InvokeFunctionUrl` and `lambda:InvokeFunction` on this function |
| fyrr | The user's OIDC token in `x-fyrr-authorization: Bearer <token>`. The adapter passes it on as the usual `Authorization` header |

The MCP endpoint is the Function URL with `/mcp` at the end. An MCP client that cannot
sign requests cannot use it directly. AWS describes
[Function URL authentication](https://docs.aws.amazon.com/lambda/latest/dg/urls-auth.html).

**To check the setup,** send a signed `GET /readyz`. It answers 200 when the reader can
serve. Then search as a user whose documents you know.

## Limits

- **The first request is slow.** A cold start fetches the secrets and prepares the
  published version. Each environment fills its own mirror in `/tmp` again.
- **One environment serves one request at a time.** More requests start more environments,
  each with its own mirror, caches, rate limits and spend limits. Above the reserved
  concurrency, Lambda answers 429.
- **New versions can arrive late.** A frozen environment does not look for them. At the
  next request, when a check is due (`reader.version_check_interval`, 30 s), the reader
  checks first and lets the request wait up to 2 s. When the check takes longer, the
  answer can come from an older version. It has `stale_version: true` once the reader
  knows of a newer one.
- **Old rights do not stay.** When the last check is more than two intervals old, the reader
  reads the current rights before it answers, or refuses the request.
- **You cannot force a refresh with `SIGHUP`.** `/admin/refresh` works only with a
  configured operator credential, sent through `x-fyrr-authorization`, and only for the
  environment that receives the request.
- **Embedding takes time.** A search that needs a new embedding waits for the provider.
  The cache of query embeddings lives in one environment.
- **Not tried:** real login and embedding services, long-lived event streams (SSE) and
  streamed responses. The trial covered complete, buffered MCP calls. It did refresh the
  signing keys of the login service after an idle time; check that yours can be reached
  then, also after a key change.
