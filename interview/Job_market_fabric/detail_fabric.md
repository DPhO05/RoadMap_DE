# Job Market Data Platform: bản lai AWS và Microsoft Fabric

Tài liệu thiết kế, bản lai v0.3, ngày 2026-12-03. Tài liệu giải thích phần nào của thiết kế AWS được chuyển sang Microsoft Fabric, vì sao, dùng thế nào, và mất gì.

**Trạng thái:** đây là thiết kế. Chưa có code pipeline. Chưa có gì chạy trên AWS hay Fabric. Các quy tắc MERGE của Silver và nạp Gold đã được kiểm bằng DuckDB với dữ liệu giả. Bản Delta và bản T-SQL chưa chạy. Ba điểm dừng, resume, hạn dùng và trạng thái đã lưu của agent đã được kiểm bằng LangGraph trên máy cá nhân, với dữ liệu giả và không có LLM. Quy tắc lưu checkpoint trên DynamoDB mới kiểm bằng bản giả lập. Đăng nhập và việc nới bộ lọc do agent tự thêm thì chưa kiểm. Chưa nguồn tin nào được duyệt điều khoản.

Đây là một biến thể. Thiết kế AWS thuần vẫn là lựa chọn rẻ hơn, ước tính 19 đến 24 USD mỗi tháng. Biến thể này đắt hơn. Nó chuyển Bronze tới Gold sang Fabric, giữ nguyên các quy tắc, và cho analyst dùng Power BI.

Ký hiệu: `[S12]` trỏ tới trang ở mục 12. "chưa kiểm" là chưa mở được trang nào nói rõ điều đó, hoặc chưa chạy thử. Mọi đoạn code đều ghi "mẫu, chưa chạy", trừ hai đoạn Python ở mục 6.1.

## 1. Dự án làm gì

1. Dự án gom tin tuyển dụng từ các nguồn công khai vào một kho dữ liệu có lịch sử.
2. Nguồn là trang web và API, không có log thay đổi. Pipeline phải tự phát hiện tin mới, tin đổi, tin đóng (CDC).
3. Mọi bước ghi của ETL được thiết kế để chạy lại cùng một raw run mà không thêm dòng (idempotency).
4. Analyst xem xu hướng thị trường bằng Power BI. Người tìm việc hỏi một agent để tìm việc, match CV, hỏi số liệu.
5. Trong bản lai, AWS lo crawl, file raw và agent. Fabric lo Bronze tới Gold, điều phối ETL và phục vụ analyst.

## 2. Hình

![Job Market Data Platform HLD, AWS and Microsoft Fabric](job_market_fabric_hld.png)

Hình có 12 bước đánh số. Mục 7 đi theo đúng 12 bước này.

| Bước | Việc | Nền |
|---|---|---|
| 1 | EventBridge Scheduler khởi động một crawl run cho mỗi nguồn | AWS |
| 2 | Step Functions chạy crawl | AWS |
| 3 | Lambda crawler tải trang và API | AWS |
| 4 | Crawler lưu raw vào S3, ghi manifest sau cùng | AWS |
| 5 | Fabric pipeline chạy theo lịch mỗi ngày, gọi bước 6 tới 9 theo thứ tự, rồi so chỉ số | Fabric |
| 6 | Notebook Bronze đọc các raw run có manifest qua S3 shortcut, MERGE vào Bronze | Fabric |
| 7 | Notebook Silver làm sạch, che dữ liệu cá nhân, SCD2 MERGE, kiểm tra, rồi ghi ledger | Fabric |
| 8 | Refresh SQL analytics endpoint, rồi Warehouse nạp Gold trong một transaction có so số dòng | Fabric |
| 9 | Pipeline xuất bản trích Gold và job documents ra Lakehouse Files, ghi manifest sau cùng | Fabric |
| 10 | Lambda export puller kéo bản xuất về S3 | AWS |
| 11 | Analyst xem Power BI qua Direct Lake semantic model | Fabric |
| 12 | Người tìm việc hỏi agent. Agent đọc Athena và Bedrock Knowledge Bases. Khi cần người quyết, agent lưu checkpoint và dừng | AWS |

## 3. Bảng trước và sau

| Thành phần | Thiết kế AWS cũ | Bây giờ | Kết quả |
|---|---|---|---|
| Lịch và workflow crawl | EventBridge Scheduler, Step Functions | Như cũ | giữ |
| Crawler | Lambda | Như cũ | giữ |
| Khoá API của nguồn | Secrets Manager | Như cũ | giữ |
| Raw | S3, file có versioning mà thiết kế không bao giờ sửa (never edited) | Như cũ | giữ |
| Đường đưa raw sang ETL | Glue đọc S3 cùng account | OneLake S3 shortcut, chỉ đọc | mới |
| Bronze, Silver | Iceberg, Glue PySpark | Bảng Delta trong Lakehouse, notebook Spark | thay |
| Catalog | Glue Data Catalog | Metadata bảng của Lakehouse | thay |
| Kiểm chất lượng | Glue Data Quality | Kiểm tra viết trong notebook, bảng quarantine | thay |
| Ledger Bronze, Silver (load ledger) | Bảng Iceberg | Bảng Delta | thay |
| Gold | Redshift Serverless | Fabric Warehouse | thay |
| Silver sang Gold | Redshift đọc Silver tại chỗ | Warehouse đọc qua SQL analytics endpoint, có refresh và so số dòng | thay |
| Điều phối ETL | Step Functions ETL | Fabric pipeline | thay |
| SQL ad hoc trên Silver | Athena | SQL analytics endpoint | thay |
| Quyền người đọc | Lake Formation | OneLake security cho Silver, quyền SQL cho Gold | thay |
| Phục vụ analyst | SQL trên Redshift, Lambda gửi báo cáo | Direct Lake semantic model, Power BI. Fabric data agent là tuỳ chọn | thay |
| Agent cho người tìm việc | Lambda, Bedrock, Guardrails | Như cũ, thêm điểm dừng hỏi người dùng và checkpoint (mục 6.1) | giữ và thêm |
| Checkpoint của agent | Không có | Một bảng DynamoDB (mục 6.1) | mới |
| Vector index | Bedrock Knowledge Bases trên S3 Vectors | Như cũ | giữ |
| SQL của agent | Redshift Gold | Athena trên bản sao phục vụ (serving copy) ở S3 | đổi nguồn |
| Job documents | Glue ETL ghi ra S3 | Notebook ghi từ Silver, export puller đồng bộ về S3 | thay |
| IAM, KMS, CloudWatch, SNS, Budgets | Có | Như cũ, chỉ cho phần AWS | giữ |
| Triển khai | CDK, GitHub Actions | CDK cho AWS. Git integration, fabric-cicd, variable library cho Fabric | giữ và thêm |
| Compute của kho | Redshift tự ngủ | Capacity F2, pause theo lịch | mới |

## 4. Chín câu hỏi thiết kế

Trạng thái: `GA` là trang ghi generally available. `không nhãn` là trang không ghi preview và không ghi GA. `preview` là trang ghi preview.

| # | Câu hỏi | Chọn | Trạng thái | Nguồn | Chi tiết |
|---|---|---|---|---|---|
| 1 | Raw trên S3 tới Fabric thế nào | S3 shortcut với service principal và IAM role | không nhãn | [S1], [S2] | mục 5.1 |
| 2 | Fabric biết crawl xong thế nào | Lịch cố định cộng kiểm manifest | không nhãn | [S7] | mục 5.4 |
| 3 | Bronze, Silver | Bảng Delta trong Lakehouse, notebook Spark | GA (runtime) | [S14], [S15] | mục 5.2 |
| 4 | Gold ở đâu | Warehouse | GA (MERGE) | [S11], [S12], [S13] | mục 5.3 |
| 5 | Điều phối | Fabric pipeline cho ETL, Step Functions cho crawl | không nhãn | [S7], [S8] | mục 5.4 |
| 6 | Phục vụ | Direct Lake và Power BI cho analyst. Agent đọc bản sao trên S3 | không nhãn | [S21], [S6] | mục 5.5, 5.7 |
| 7 | Bảo mật | OneLake security, quyền SQL, hai danh tính liên cloud | GA theo engine | [S24], [S2], [S29] | mục 5.6 |
| 8 | Triển khai | Git integration, fabric-cicd, variable library, CDK | không nhãn | [S33], [S35] | mục 5.8 |
| 9 | Chi phí | F2, pause theo lịch | không nhãn | [S38], [S41] | mục 9 |

## 5. Các phần được thay

### 5.1 Đường đưa raw sang Fabric: OneLake S3 shortcut

**Chức năng**

- Shortcut là một thư mục trong Lakehouse trỏ tới bucket raw trên S3. Spark đọc file ngay tại S3, không chép.
- Shortcut chỉ đọc: "S3 shortcuts are read-only. They don't support write operations regardless of the user's permissions." [S1]

**Tại sao dùng**

| Tiêu chí | S3 shortcut | Copy job hoặc Copy activity | Lambda ghi thẳng vào OneLake |
|---|---|---|---|
| Credential | Service principal của Entra cộng IAM role, AWS cấp credential tạm qua STS [S2] | Chỉ có Access Key của IAM user [S4] | Lambda sẽ phải giữ danh tính Entra |
| Dữ liệu cá nhân | Raw chỉ nằm ở S3 | Raw có thêm một bản ở OneLake | Raw nằm ở OneLake |
| Egress | Trả mỗi lần đọc, 1 đến 2 GB mỗi tháng | Trả một lần | Không |
| Trùng lặp | Không có bản sao nên không lệch | Sẽ phải theo dõi file nào đã chép | Không |
| Replay | Đọc lại đúng file gốc trên S3 | Đọc lại bản ở OneLake | Versioning của OneLake: chưa kiểm |

- Thiết kế chọn S3 shortcut. Lý do chính là credential: Copy job và Copy activity chỉ nhận Access Key [S4], tức là một khoá AWS dài hạn nằm ở Fabric.
- Raw là file mà thiết kế không bao giờ sửa, nên một đường chỉ đọc là đủ. Nguồn sự thật vẫn là một bucket có versioning.
- Lambda ghi thẳng vào OneLake bị loại vì khi capacity pause, mọi thao tác OneLake bị từ chối [S6]. Crawl sẽ lỗi khi ghi.

**Dùng như thế nào**

1. Tạo một app trong Entra, có client secret. Trang ghi cách này "currently supports only the service principal-based approach; OAuth and Workspace Identity aren't yet supported" [S2].
2. Trong AWS IAM, tạo OIDC identity provider cho tenant Entra, rồi tạo role có `s3:GetObject`, `s3:ListBucket`, `s3:GetBucketLocation` trên bucket raw [S1], [S2].
3. Bucket mã hoá bằng SSE-KMS, nên role cần thêm `kms:Decrypt` trên khoá của bucket. Thiếu quyền này thì Fabric nhận lỗi 403 [S1].
4. Trong Fabric, tạo connection kiểu Service Principal, điền RoleARN, rồi tạo shortcut `Files/raw` trỏ tới bucket raw. Bucket này chỉ chứa raw.
5. Client secret nằm trong connection của Fabric. Một bản sao nằm ở Key Vault để phục vụ việc xoay secret.
6. Tắt shortcut cache, để không có bản raw nào lưu trong Fabric. Cache là tuỳ chọn, giữ file 1 đến 28 ngày [S3].
7. Notebook Bronze liệt kê manifest ở `source=<nguồn>/_manifests/dt=<ngày>/run_id=<id>.json` và chỉ nạp run có manifest.

```json
// mẫu, chưa chạy: trust policy của IAM role, rút gọn từ [S2]
{
  "Effect": "Allow",
  "Principal": { "Federated": "arn:aws:iam::<account>:oidc-provider/sts.windows.net/<tenant-id>/" },
  "Action": "sts:AssumeRoleWithWebIdentity",
  "Condition": { "StringEquals": {
    "sts.windows.net/<tenant-id>/:sub": "<object id của service principal>",
    "sts.windows.net/<tenant-id>/:aud": "https://analysis.windows.net/powerbi/connector/AmazonS3" } }
}
```

```python
# mẫu, chưa chạy: notebook Bronze chọn run đang chờ, cũ trước
manifests = spark.read.json("Files/raw/source=*/_manifests/dt=*/run_id=*.json")   # đọc qua shortcut
done = spark.table("ops.load_ledger").where("layer = 'bronze'").select("run_id")
pending = manifests.join(done, "run_id", "left_anti").orderBy("run_ts")
```

**Đánh đổi**

- Vẫn còn một client secret của Entra. Không có khoá AWS dài hạn, nhưng secret này sẽ phải xoay bằng tay ở cả connection lẫn Key Vault.
- Hai trang tài liệu không khớp nhau về credential. Trang tạo shortcut chỉ nêu khoá của IAM user [S1]. Trang tích hợp Entra nêu service principal với RoleARN [S2]. Thiết kế theo [S2] và chưa chạy thử.
- Shortcut bỏ qua Lake Formation. Ai là Admin, Member, Contributor của workspace đều đọc được raw [S26].
- Bucket không được nằm sau VPC hay firewall nếu không có gateway [S1].
- Mỗi lần đọc trả egress của AWS: 0,12 USD mỗi GB từ Singapore [S42].

**Câu hỏi thiết kế**

- *Vì sao không dùng Copy job?* Connector Amazon S3 của Copy job chỉ nhận Access Key [S4]. Shortcut dùng được service principal với IAM role [S2], và raw không bị nhân thành hai bản.
- *Shortcut có lộ dữ liệu cá nhân không?* Nó đọc bằng một credential uỷ quyền, không theo người dùng. Thiết kế giới hạn role ở bucket raw và giữ số Contributor của workspace ở mức ít nhất.

### 5.2 Bronze và Silver: Lakehouse (Delta) với notebook Spark

**Chức năng**

- Bronze giữ trang đã tải ở dạng bảng, nội dung không đổi. Silver giữ tin đã làm sạch, có lịch sử SCD Type 2.
- Một Lakehouse `lh_jobmarket` có ba schema: `bronze`, `silver`, `ops`. Schema `ops` chứa ledger, bảng tạm và quarantine.

**Tại sao dùng**

- Delta là định dạng chuẩn của mọi engine trong Fabric [S14]. Direct Lake và SQL analytics endpoint đọc thẳng bảng Delta.
- Nếu giữ Iceberg trên S3, Fabric chỉ đọc được qua lớp chuyển đổi metadata. Lớp này hỏng khi gặp equality delete và giới hạn bảng dưới 5.000 commit [S60].
- Engine vẫn là Spark. Notebook chạy Runtime 2.0, là bản GA mặc định [S15]. Logic Spark dự kiến không cần tính năng nào chỉ có ở Glue.
- Materialized lake view không hợp cho Silver, vì nó được khai báo bằng một câu SELECT [S61]. SCD2 cần trạng thái và luật đóng tin.

**Dùng như thế nào**

1. **Bronze.** MERGE theo `source, url, fetched_at`. Sau đó so số dòng của run với manifest. Lệch thì dừng, không ghi ledger.
2. **Silver, chuẩn bị.** Parse, làm sạch, che dữ liệu cá nhân, tính hash trên cột nghiệp vụ. Mỗi `job_key` giữ một dòng.
3. **Silver, kiểm chất lượng.** Dòng hỏng đi vào `ops.quarantine`. Nếu kiểm tra mức run thất bại thì notebook báo lỗi và pipeline dừng trước Gold.
4. **Silver, bảng tạm.** Mỗi run có một bảng tạm riêng, ghi trước khi MERGE. Mỗi tin thay đổi có một dòng `end` (kết thúc bản cũ) và một dòng `open` (mở bản mới).
5. **Silver, MERGE.** Dòng `end` khớp theo `job_key` và cờ bản hiện hành. Dòng `open` khớp theo `job_key` và `valid_from`. Không khớp theo cờ đang mở. Không khớp theo hash.
6. **Đóng tin.** Một lệnh UPDATE riêng, chỉ đặt `closed_at`. Dòng đã đóng vẫn là bản hiện hành. Thấy lại tin đã đóng thì mở bản mới.
7. **Kiểm tra sau MERGE.** Mỗi `job_key` có đúng một dòng hiện hành, và không có hai dòng trùng `job_key, valid_from`. Sai thì notebook báo lỗi và không ghi ledger.
8. **Ledger.** Ghi `ops.load_ledger` sau cùng. `expected_rows` được Spark đếm từ chính bảng Silver: số dòng có `created_run_id` hoặc `closed_run_id` bằng run. Không đếm từ bảng tạm.
9. **Bảo trì.** Một notebook chạy OPTIMIZE và VACUUM hằng tuần, ngoài giờ ETL. VACUUM giữ mặc định 7 ngày [S17].

```sql
-- mẫu, chưa chạy trên Delta. Bản DuckDB của đúng logic này đã chạy (mục 10).
-- Bảng tạm của run: chỉ gồm tin mới, tin đổi hash, hoặc tin đã đóng nay thấy lại,
-- với fetched_at lớn hơn valid_from và closed_at của bản hiện hành.
MERGE INTO silver.job_posting AS t
USING ops.stg_silver_r42 AS s                       -- một bảng tạm cho mỗi run
ON t.job_key = s.job_key
   AND ( (s.op = 'end'  AND t.is_current = true AND t.valid_from < s.fetched_at)
      OR (s.op = 'open' AND t.valid_from = s.fetched_at) )
WHEN MATCHED AND s.op = 'end'
             AND (t.closed_at IS NULL OR s.fetched_at > t.closed_at)
  THEN UPDATE SET t.is_current = false, t.valid_to = s.fetched_at
WHEN NOT MATCHED AND s.op = 'open'
  THEN INSERT (job_key, content_hash, title, city, salary_min, salary_max,
               valid_from, valid_to, is_current, closed_at, created_run_id, closed_run_id)
       VALUES (s.job_key, s.content_hash, s.title, s.city, s.salary_min, s.salary_max,
               s.fetched_at, NULL, true, NULL, s.run_id, NULL);

-- mẫu, chưa chạy: đóng tin, chỉ đặt closed_at, dòng vẫn là bản hiện hành
UPDATE silver.job_posting
SET closed_at = :run_ts, closed_run_id = :run_id
WHERE is_current = true AND closed_at IS NULL AND :run_ts > valid_from
  AND job_key IN (SELECT job_key FROM ops.stg_silver_closes_r42);

-- mẫu, chưa chạy: kiểm tra sau MERGE, cả hai query phải trả 0 dòng
SELECT job_key FROM silver.job_posting
GROUP BY job_key HAVING SUM(CASE WHEN is_current THEN 1 ELSE 0 END) <> 1;
SELECT job_key, valid_from FROM silver.job_posting
GROUP BY job_key, valid_from HAVING COUNT(*) > 1;
```

Vì sao dòng `open` khớp theo `valid_from`: nếu cùng một run được MERGE hai lần với cùng bảng tạm, dòng `open` lần hai khớp đúng phiên bản đã chèn, nên không chèn lần nữa.

**Hai run chạy chồng: phát hiện được, không ngăn được**

- Hai lần chạy giống hệt nhau chồng lên nhau thì an toàn, nhờ cách khớp ở trên.
- Còn một ca hở. Run X lập bảng tạm, rồi một run mới hơn Y MERGE xong trước, rồi X mới MERGE. Khi đó X chèn một dòng hiện hành thứ hai.
- Thiết kế không ngăn ca này. Kiểm tra sau MERGE phát hiện nó, notebook báo lỗi, ledger không được ghi, và Gold không nạp run đó.
- Cách sửa là rebuild nguồn đó từ Bronze (mục 5.4).

**Đánh đổi**

- Mất Glue Data Quality và DQDL. Kiểm tra sẽ phải tự viết và tự đẩy dòng hỏng sang quarantine.
- Ledger và bảng dữ liệu vẫn là hai commit. Lakehouse không có transaction nhiều bảng [S13]. MERGE idempotent che khoảng hở này.
- Bảng Delta không nằm trong Git [S34]. DDL sẽ phải nằm trong notebook.
- Hai MERGE chạy cùng lúc, hoặc MERGE với OPTIMIZE, có thể xung đột [S18]. Vì vậy bảo trì chạy ngoài giờ ETL.
- Bronze chứa nguyên văn trang, nên dữ liệu cá nhân trong tin có mặt ở OneLake.

**Câu hỏi thiết kế**

- *MERGE vào Silver khớp theo cột nào? Tin đổi A, B rồi về A thì sao?* Khớp theo `job_key` và cờ bản hiện hành. Khớp theo hash thì dòng A mới khớp dòng A cũ, lịch sử sai.
- *Job chết sau MERGE và trước khi ghi ledger thì sao?* Lần chạy lại thấy run vẫn đang chờ. Bảng tạm tính lại sẽ rỗng. `expected_rows` vẫn đúng vì nó đếm từ bảng Silver.

### 5.3 Gold: Fabric Warehouse

**Chức năng**

- Gold là các bảng phân tích không có cột dữ liệu cá nhân: `gold.fact_job_posting`, `gold.dim_date` và `gold.load_ledger`.
- Fact giữ trạng thái hiện tại của mỗi `job_key`. Mỗi lần nạp chỉ MERGE các tin mà run đó chạm tới.

**Tại sao dùng**

- Quy tắc mạnh nhất của thiết kế là fact và ledger commit cùng nhau. Warehouse có transaction nhiều bảng. Lakehouse thì không [S13].
- Analyst đọc nhiều bảng Gold một lúc. Transaction giúp họ thấy mọi bảng cùng đổi hoặc cùng không đổi [S11].
- So với Redshift Serverless: cùng mô hình SQL và MERGE. T-SQL MERGE trong Warehouse là GA [S12].
- Nếu đặt Gold trong Lakehouse thì không còn độ trễ endpoint, nhưng mỗi bảng Delta commit riêng. Thiết kế chấp nhận thêm một bước đối soát để giữ transaction.

**Dùng như thế nào**

1. Pipeline chạy activity Refresh SQL analytics endpoint [S19]. Endpoint được một tiến trình nền đồng bộ, nên có thể trễ so với Delta [S50].
2. Một Lookup activity trên Warehouse lấy các run có trong ledger Silver mà chưa có trong `gold.load_ledger`, xếp theo `run_ts` [S54].
3. Vì danh sách lấy từ hiệu của hai ledger, một run nạp Gold thất bại hôm nay sẽ được lấy lại ở lần chạy hôm sau.
4. ForEach chạy tuần tự, mỗi run gọi stored procedure `gold.load_run` [S8].
5. Trong một transaction: kiểm ledger, CTAS mọi phiên bản của các tin mà run chạm tới, so số dòng, MERGE fact, ghi ledger bằng MERGE, rồi COMMIT.
6. Số dòng lệch, hoặc bất kỳ lệnh nào lỗi, thì CATCH làm ROLLBACK rồi báo lỗi. Pipeline refresh endpoint lần nữa rồi thử lại một lần (mục 5.4).
7. `first_seen` là `MIN(valid_from)` của `job_key`, tính từ mọi phiên bản. Nhờ vậy nạp bù nhiều run vẫn cho ngày đúng.
8. Hai lần nạp chồng nhau: Warehouse xét xung đột ở cấp bảng, lần commit sau tự rollback với lỗi 24556 hoặc 24706 [S11]. Thử lại là việc của pipeline.
9. Sau mỗi lần nạp chạy một query kiểm tra khoá, vì PRIMARY KEY trong Warehouse chỉ tạo được với `NOT ENFORCED` [S12].

```sql
-- mẫu, chưa chạy: Lookup các run chờ nạp Gold (chạy trong wh_gold, đọc ledger Silver qua endpoint)
SELECT l.run_id, l.run_ts, l.expected_rows
FROM lh_jobmarket.ops.load_ledger AS l
WHERE l.layer = 'silver'
  AND NOT EXISTS (SELECT 1 FROM gold.load_ledger AS g WHERE g.run_id = l.run_id)
ORDER BY l.run_ts;
```

```sql
-- mẫu, chưa chạy: DDL của Gold, chạy lại được ở mỗi lần triển khai (mục 5.8)
IF SCHEMA_ID('gold') IS NULL EXEC('CREATE SCHEMA gold');
IF OBJECT_ID('gold.fact_job_posting') IS NULL CREATE TABLE gold.fact_job_posting (
  job_key varchar(64) NOT NULL, title varchar(8000), city varchar(8000),   -- bằng độ dài ở endpoint [S56]
  salary_min bigint, salary_max bigint,
  first_seen datetime2(6) NOT NULL, first_seen_date date NOT NULL,
  is_open int NOT NULL);                          -- 1 hoặc 0, để DAX và SQL cùng viết is_open = 1
IF OBJECT_ID('gold.dim_date') IS NULL CREATE TABLE gold.dim_date (   -- nạp một lần, mỗi ngày đúng một dòng, 2026-01-01 tới 2035-12-31
  [date] date NOT NULL, [year] int NOT NULL, [month] int NOT NULL, month_name varchar(20) NOT NULL);
IF OBJECT_ID('gold.load_ledger') IS NULL CREATE TABLE gold.load_ledger (
  run_id varchar(64) NOT NULL, rows_loaded bigint NOT NULL, run_ts datetime2(6) NOT NULL);
```

```sql
-- mẫu, chưa chạy trên Warehouse. Bản DuckDB của logic này đã chạy (mục 10), trừ cột first_seen_date. Ở đó is_open là BOOLEAN, không phải int.
CREATE PROCEDURE gold.load_run
  @run_id varchar(64), @run_ts datetime2(6), @expected_rows bigint
AS
BEGIN
 BEGIN TRY                                       -- không có CATCH thì một lệnh lỗi giữa chừng có thể không rollback [S65]
  BEGIN TRAN;
  IF EXISTS (SELECT 1 FROM gold.load_ledger WHERE run_id = @run_id)
  BEGIN
    COMMIT; RETURN;                              -- run đã nạp: không làm gì
  END;

  CREATE TABLE gold.stg_run AS                   -- CTAS chạy được trong transaction [S11]
  SELECT s.job_key, s.title, s.city, s.salary_min, s.salary_max,
         s.valid_from, s.closed_at, s.is_current,
         CASE WHEN s.created_run_id = @run_id OR s.closed_run_id = @run_id THEN 1 ELSE 0 END AS in_run
  FROM lh_jobmarket.silver.job_posting AS s      -- truy vấn chéo, qua SQL analytics endpoint
  WHERE s.job_key IN (SELECT job_key FROM lh_jobmarket.silver.job_posting
                      WHERE created_run_id = @run_id OR closed_run_id = @run_id);

  IF (SELECT COALESCE(SUM(in_run), 0) FROM gold.stg_run) <> @expected_rows   -- không thấy dòng nào cũng là lệch
    THROW 50001, 'Silver chua dong bo, thu lai', 1;   -- nhảy xuống CATCH

  MERGE gold.fact_job_posting AS t
  USING (SELECT * FROM (
           SELECT job_key, title, city, salary_min, salary_max, closed_at, is_current,
                  MIN(valid_from) OVER (PARTITION BY job_key) AS first_seen
           FROM gold.stg_run) AS x
         WHERE is_current = 1) AS s
     ON t.job_key = s.job_key
  WHEN MATCHED THEN UPDATE SET
       t.title = s.title, t.city = s.city,
       t.salary_min = s.salary_min, t.salary_max = s.salary_max,
       t.first_seen = s.first_seen, t.first_seen_date = CAST(s.first_seen AS date),
       t.is_open = CASE WHEN s.closed_at IS NULL THEN 1 ELSE 0 END
  WHEN NOT MATCHED THEN
       INSERT (job_key, title, city, salary_min, salary_max, first_seen, first_seen_date, is_open)
       VALUES (s.job_key, s.title, s.city, s.salary_min, s.salary_max, s.first_seen,
               CAST(s.first_seen AS date), CASE WHEN s.closed_at IS NULL THEN 1 ELSE 0 END);

  MERGE gold.load_ledger AS l                    -- MERGE theo run_id, không INSERT trần
  USING (SELECT @run_id AS run_id) AS s ON l.run_id = s.run_id
  WHEN NOT MATCHED THEN
       INSERT (run_id, rows_loaded, run_ts) VALUES (@run_id, @expected_rows, @run_ts);

  DROP TABLE gold.stg_run;
  COMMIT;
 END TRY
 BEGIN CATCH
  IF @@TRANCOUNT > 0 ROLLBACK;                   -- fact, ledger và stg_run cùng quay lại
  THROW;                                         -- báo lỗi cho pipeline
 END CATCH
END;
```

**Đánh đổi**

- Warehouse đọc Silver qua SQL analytics endpoint, không đọc thẳng Delta. Thêm bước refresh và so số dòng.
- Cột STRING của Delta hiện ra ở endpoint là `varchar(8000)` [S56]. Vì vậy mô tả dài của tin không đi qua endpoint. Job documents được notebook ghi thẳng từ Delta (mục 5.7).
- Activity refresh có thể lỗi khi có tiến trình khác đang ghi Lakehouse [S19]. Vì vậy nó chạy sau khi notebook đã xong.
- Warehouse không tự pause riêng như Redshift Serverless. Nó ngừng theo capacity [S39].
- Không có ràng buộc khoá được ép, và không còn `ClientToken` của Redshift Data API. Thay bằng kiểm ledger trong transaction.
- Warehouse không có kiểu vector [S12], nên vector index không nằm ở Gold.

**Câu hỏi thiết kế**

- *Endpoint chưa đồng bộ thì Gold có nạp thiếu không?* Không âm thầm. Số dòng đọc được phải bằng số Spark đã đếm và ghi vào ledger Silver. Lệch thì rollback cả fact lẫn ledger.
- *Hai lần nạp Gold chạy chồng thì sao?* Snapshot isolation, xung đột xét ở cấp bảng. Lần commit sau rollback. Lần thử lại thấy run đã có trong ledger và thoát.

### 5.4 Điều phối ETL: Fabric pipeline

**Chức năng**

- Pipeline `pl_daily_etl` chạy mỗi ngày một lần: Bronze, Silver, refresh endpoint, Gold, xuất bản phục vụ, rồi so chỉ số.
- Step Functions vẫn điều phối crawl. Hai bên không gọi nhau. Chúng nối với nhau bằng manifest trên S3.

**Tại sao dùng**

Câu hỏi thứ nhất: Fabric biết crawl xong bằng cách nào.

| Cách | Khi bắn hai lần | Cần gì thêm | Chọn |
|---|---|---|---|
| Lịch cố định, notebook kiểm manifest | Lần hai, nếu chạy sau khi lần một đã xong, không thấy run nào đang chờ | Không cần credential từ AWS sang Fabric | chọn |
| Step Functions gọi Job Scheduler REST API [S10] | Như trên, nhờ ledger | AWS sẽ phải giữ danh tính Entra. Lệnh gọi lỗi khi capacity pause. Vẫn cần lịch dự phòng | không |
| Event trigger | Chưa kiểm | Trang lấy ví dụ sự kiện OneLake và Azure Blob, không nhắc S3 [S7] | không |

Câu hỏi thứ hai: vì sao không để Step Functions điều phối cả ETL.

- Pipeline gọi notebook, stored procedure, refresh endpoint, Lookup và Copy bằng activity có sẵn, có retry theo activity [S20].
- Step Functions muốn gọi Fabric sẽ phải giữ danh tính Entra và tự thăm dò trạng thái job qua REST API [S9].
- Pipeline nằm cùng workspace với item nó gọi, nên triển khai cùng một lượt với chúng.

**Dùng như thế nào**

```text
mẫu, chưa chạy: pl_daily_etl
lịch: mỗi ngày 06:15, ngày kết thúc 2099 (bắt buộc có ngày kết thúc [S7])
tham số: rebuild_source = ''

1. Notebook nb_bronze                      workspace identity, retry 2, Increasing Delay
2. Notebook nb_silver                      workspace identity, retry 2
3. Refresh SQL analytics endpoint          đọc Output status; If status = Failure thì Fail activity
4. Lookup trên Warehouse                   run có ở ledger Silver, chưa có ở gold.load_ledger, ORDER BY run_ts
5. ForEach, Sequential, trên kết quả Lookup
     a. Stored procedure gold.load_run(run_id, run_ts, expected_rows)
     b. nếu a lỗi: Refresh SQL analytics endpoint, kiểm Output status
     c. Stored procedure gold.load_run lần hai. Lỗi nữa thì pipeline dừng, run vẫn ở trạng thái chờ
6. Copy: query trên Warehouse  ->  Files/export/_incoming/<pipeline RunId>/*.parquet
7. Notebook nb_export                      cấp export_seq, ghi job documents, liệt kê file, ghi manifest sau cùng
8. Notebook nb_metric_check                refresh model, so DAX với SQL trên đúng export_seq (mục 5.5)
```

- **Trạng thái của refresh.** Activity refresh ghi Success, NotRun hoặc Failure trong Output, và trang dặn không nhầm với trạng thái của activity [S19]. Vì vậy pipeline đọc Output và tự báo lỗi bằng If Condition và Fail activity [S59].
- **Retry.** Mỗi activity đặt số lần thử từ 1 đến 1000, kiểu Fixed hoặc Increasing Delay [S20]. Retry chạy lại cả activity, nên mọi bước được thiết kế để chạy lại được.
- **Thử lại Gold.** Lần thử thứ hai luôn đi sau một lần refresh mới. Nếu vẫn lỗi, bước 4 của ngày hôm sau lấy lại run đó.
- **Chạy chồng.** Chỉ có một lịch. Trang cài đặt concurrency của pipeline: chưa kiểm. Chạy chồng được phát hiện, không được ngăn (mục 5.2). Ở Gold, xung đột ghi làm một bên rollback.
- **Backfill.** Run đang chờ của Bronze và Silver bằng manifest trừ ledger. Của Gold bằng ledger Silver trừ ledger Gold. Hôm nào lỡ thì hôm sau tự nạp bù.
- **Cũ trước (oldest first).** Notebook xếp run theo `run_ts` của manifest. Lookup có `ORDER BY run_ts`. ForEach bật Sequential [S8].
- **Giới hạn Lookup.** Lookup trả tối đa 5.000 dòng và 4 MB [S54]. Mỗi ngày chỉ có vài run, nên giới hạn này chỉ chạm khi tồn hàng nghìn run.
- **`run_id` và `run_ts`.** Lấy từ manifest raw, không lấy từ id của pipeline run. Pipeline chạy lại có id mới, còn manifest thì không đổi.

**Rebuild một nguồn**

1. Tham số `rebuild_source` cho notebook Silver tính lại một nguồn từ Bronze, chạy lại từng run theo thứ tự cũ trước.
2. Notebook thay toàn bộ dòng Silver của nguồn đó trong một commit Delta bằng `replaceWhere` [S16], rồi ghi lại các dòng ledger của nguồn.
3. Sau đó Gold nạp lại nguồn đó trong một transaction: xoá và chèn lại fact của nguồn, xoá và chèn lại các dòng ledger của nguồn, có so số dòng.
4. Phần rebuild chưa có trong bài kiểm DuckDB và chưa chạy trên Fabric.

**Danh tính chạy pipeline**

- Notebook activity chạy được bằng workspace identity [S28].
- Stored procedure, Lookup và Copy dùng connection của Warehouse và Lakehouse. Hai connector này chỉ ghi kiểu xác thực Organizational account [S55].
- Hệ quả: một tài khoản người dùng hoặc một tài khoản dịch vụ của Entra sẽ sở hữu các connection đó. Pipeline không chạy trọn vẹn bằng workspace identity.
- Cách giữ mật khẩu, MFA và hạn token của tài khoản đó: chưa kiểm.

**Đánh đổi**

- Mất Distributed Map và lịch sử thực thi chi tiết của Step Functions. ETL không cần Distributed Map.
- Lịch bắt buộc có ngày kết thúc và tối đa 20 lịch mỗi pipeline [S7].
- Email báo lỗi chỉ gửi cho run theo lịch, không gửi cho run bấm tay [S7].
- Run conditions và interval schedule còn preview [S7], nên thiết kế không dùng.
- Nếu capacity đang pause lúc lịch bắn thì run có được chạy bù không: chưa kiểm.
- Đường nối "khi lỗi" giữa hai activity, và việc lồng If Condition trong ForEach: chưa kiểm trên Fabric.

**Câu hỏi thiết kế**

- *Lịch bắn hai lần thì sao?* Nếu lần một đã xong, lần hai không thấy run nào chờ. Nếu hai lần chồng nhau, kiểm tra sau MERGE và xung đột ghi ở Gold phát hiện (detected), không ngăn.
- *Sao không trigger bằng event khi file về?* Mỗi nguồn crawl riêng, nên event sẽ bắn nhiều lần mỗi ngày. Lịch cộng manifest đơn giản hơn và không cần credential từ AWS sang Fabric.

### 5.5 Phục vụ analyst: SQL analytics endpoint, Direct Lake, Power BI

**Chức năng**

- Power BI hiển thị xu hướng thị trường từ Gold qua một Direct Lake semantic model.
- SQL analytics endpoint cho analyst chạy T-SQL chỉ đọc trên Silver, thay Athena.
- Fabric data agent là tuỳ chọn cho analyst hỏi bằng tiếng Anh.

**Tại sao dùng**

- Direct Lake đọc thẳng file Delta của Gold, không import và không lịch refresh dữ liệu. Refresh chỉ chép metadata [S21].
- Thiết kế AWS không có lớp BI. Analyst sẽ phải viết SQL trên Redshift hoặc chờ email từ Lambda báo cáo.
- Direct Lake hỗ trợ Warehouse ở cả hai kiểu, on OneLake và on SQL [S21].
- Data agent không thay được agent của người tìm việc: chỉ tiếng Anh, tối đa 25 dòng (25 rows) và 25 cột, không đọc file phi cấu trúc, cần F2 trả tiền trở lên [S23].

**Dùng như thế nào**

1. Tạo semantic model `sm_job_market` kiểu Direct Lake on SQL trên `wh_gold`. Nội dung của model ở phần dưới.
2. Lý do chọn on SQL: quyền đọc Gold được cấp bằng `GRANT` của T-SQL, và on SQL kiểm quyền qua SQL endpoint [S21]. OneLake security không phủ Warehouse.
3. Tài liệu ghi Direct Lake on OneLake là lựa chọn được khuyên cho model mới [S22]. Thiết kế đi ngược lời khuyên này một cách có chủ ý, vì lý do ở bước 2.
4. Không đặt RLS bằng T-SQL trên Gold. Có RLS thì Direct Lake on SQL rơi về DirectQuery [S21], [S22].
5. Kiểm bằng `EVALUATE TABLETRAITS()`. Cột `DirectLakeFallbackInfo` phải là `None` cho mọi bảng [S22].
6. Cấp cho nhóm analyst quyền đọc item và `SELECT` trên schema `gold`.
7. Sau khi Gold commit, model thấy dữ liệu mới ở lần framing kế tiếp [S22].
8. Dưới F64, mỗi người xem báo cáo cần Power BI Pro, PPU hoặc trial cá nhân [S40].

```sql
-- mẫu, chưa chạy: quyền đọc Gold cho nhóm analyst (cú pháp tên nhóm Entra: chưa kiểm)
GRANT SELECT ON SCHEMA::gold TO [jm-analysts];
```

**Semantic model `sm_job_market`**

- **Nằm ở đâu.** Một item trong workspace, giữa `wh_gold` và báo cáo Power BI. Workspace dev và prod mỗi nơi một bản. Model giữ bảng, quan hệ và measure. Dữ liệu vẫn là file Delta của Warehouse.
- **Bảng.** `fact_job_posting`, một dòng cho mỗi `job_key`, trạng thái hiện tại. `dim_date`, một dòng cho mỗi ngày, được đánh dấu là date table.
- **Quan hệ.** `fact_job_posting[first_seen_date]` nhiều sang một `dim_date[date]`, lọc một chiều. Hai cột phải cùng kiểu, và cột phía một không được trùng, nếu trùng thì truy vấn lỗi [S21].
- **Vì sao có cột `first_seen_date`.** Trang Direct Lake nêu giới hạn của auto date/time, là cách nối bằng riêng phần ngày của cột datetime, và ghi rằng tự đánh dấu date table rồi nối bằng cột date thì được hỗ trợ [S21]. Cột được tính sẵn ở Gold.
- **Thành phố** là cột của fact. Tách `dim_city` khi thành phố có thêm thuộc tính riêng.

Bảng chỉ số chung. DAX phục vụ analyst, SQL template phục vụ agent trên bản sao S3. Hai bên phải cùng định nghĩa.

| Chỉ số | Định nghĩa | DAX | SQL template |
|---|---|---|---|
| Open postings | Tin đang mở | `CALCULATE(COUNTROWS(fact_job_posting), fact_job_posting[is_open] = 1)` | `SELECT COUNT(*) FROM fact_job_posting WHERE is_open = 1` |
| New postings | Tin thấy lần đầu trong kỳ, kể cả tin đã đóng | `CALCULATE(COUNTROWS(fact_job_posting), DATESBETWEEN(dim_date[date], from, to))` | `SELECT COUNT(*) FROM fact_job_posting WHERE first_seen_date BETWEEN :from AND :to` |
| Open with salary | Tin đang mở có lương tối thiểu | `CALCULATE([Open postings], NOT ISBLANK(fact_job_posting[salary_min]))` | `SELECT COUNT(salary_min) FROM fact_job_posting WHERE is_open = 1` |
| Salary disclosure rate | Open with salary chia Open postings | `DIVIDE([Open with salary] + 0, [Open postings])` | `SELECT CAST(COUNT(salary_min) AS double) / NULLIF(COUNT(*), 0) FROM fact_job_posting WHERE is_open = 1` |
| Average minimum salary | Trung bình lương tối thiểu của tin đang mở có lương | `CALCULATE(AVERAGE(fact_job_posting[salary_min]), fact_job_posting[is_open] = 1)` | `SELECT AVG(CAST(salary_min AS double)) FROM fact_job_posting WHERE is_open = 1` |

- **So mỗi ngày.** `nb_metric_check` refresh model trước, vì `evaluate_dax` không tự refresh model [S70]. Sau đó nó chạy năm measure bằng `evaluate_dax` và năm SQL trên Parquet của `export_seq` vừa xuất. Kỳ của New postings là 30 ngày trước ngày xuất. `evaluate_dax` cần XMLA read-only được bật [S70].
- **Khi lệch.** Sai số cho phép là 1e-6, và giá trị trống của DAX tính là 0 với ba chỉ số đếm. Lệch thì thử lại sau vài phút, vì Delta log của Warehouse có thể trễ [S43]. Vẫn lệch thì notebook báo lỗi, và email của lịch pipeline gửi đi [S7]. Bản xuất không bị chặn: lệch thường do định nghĩa hoặc độ trễ, nhưng cũng có thể do bước Copy sai, nên người phải xem.
- **Model trỏ nhầm workspace** cũng lộ ra ở bước này, khi dữ liệu dev khác dữ liệu prod.

**Đánh đổi**

- Capacity pause thì báo cáo, endpoint và Warehouse đều từ chối truy vấn [S39]. Analyst chỉ làm việc được trong khung giờ capacity bật.
- Warehouse công bố Delta log sau khi commit bằng một tiến trình nền [S43], nên model có thể thấy dữ liệu trễ. Độ trễ: chưa kiểm.
- F2 giới hạn Direct Lake ở 300 triệu dòng mỗi bảng và 10 GB mỗi model [S21]. Dự án này nhỏ hơn nhiều.
- Tốn thêm giấy phép theo đầu người. Giá Power BI Pro: chưa kiểm.
- Chỉ số vẫn viết hai lần, một bản DAX và một bản SQL. Bảng chung và phép so mỗi ngày phát hiện lệch, không ngăn được lệch. Phép so không chạy theo từng bộ lọc, trừ kỳ 30 ngày của New postings. Ngày nằm ngoài `dim_date` bị mất ở DAX mà không mất ở SQL.
- Fact mẫu chưa có skill, nên model chưa trả lời được câu hỏi theo skill, và phần khớp skill chính xác của agent chưa có bảng nguồn. Cần một bảng cầu tin và skill, nạp trong cùng transaction. Chưa thiết kế.
- Lương chưa chuẩn hoá tiền tệ và kỳ trả trong mẫu này. Trước khi đó, chỉ số lương chỉ đúng nếu mọi tin cùng đơn vị.
- `first_seen_date` theo múi giờ của `fetched_at`. Múi giờ: chưa chốt.

**Câu hỏi thiết kế**

- *Semantic model nằm ở đâu và ai dùng?* Giữa Warehouse Gold và Power BI, trong workspace Fabric. Chỉ analyst dùng. Agent chạy trên AWS và đọc bản sao S3, vì model ngừng theo capacity.
- *Direct Lake khác Import và DirectQuery thế nào?* Import chép dữ liệu vào model. DirectQuery gửi SQL xuống nguồn. Direct Lake nạp cột từ file Delta vào bộ nhớ khi cần, nên không có bước refresh dữ liệu.
- *Sao không dùng Fabric data agent cho người tìm việc?* Nó không nhận tiếng Việt, không đọc file CV, và trả tối đa 25 dòng. Nó chỉ hợp cho analyst hỏi số liệu bằng tiếng Anh.

### 5.6 Bảo mật: OneLake security, quyền SQL, Key Vault, danh tính

**Chức năng**

- Chặn người đọc thấy cột dữ liệu cá nhân của Silver. Cấp quyền đọc Gold. Giữ secret. Nối danh tính giữa AWS và Fabric.

**Tại sao dùng**

- Lake Formation chỉ quản dữ liệu trên AWS. Khi Bronze và Silver nằm ở OneLake thì quyền sẽ phải đặt ở OneLake security.
- OneLake security đặt quyền bảng, cột, dòng một lần cho Spark, SQL analytics endpoint và Direct Lake on OneLake [S24].
- OneLake security không phủ Warehouse. Gold dùng `GRANT` của T-SQL [S27].

**Dùng như thế nào**

1. **Vai trò workspace.** Kỹ sư và workspace identity là Contributor. Analyst chỉ là Viewer. Admin, Member, Contributor không bị OneLake role chặn [S24], [S26].
2. **Silver.** Tạo OneLake role cho analyst, bỏ các cột dữ liệu cá nhân. Xoá role `DefaultReader` [S24].
3. **Endpoint.** Chuyển SQL analytics endpoint sang user identity mode. Endpoint mới mặc định ở delegated mode, và chỉ user identity mode mới áp OneLake role [S25].
4. **Lúc chuyển mode.** Việc này cần Admin hoặc Member, và huỷ mọi truy vấn đang chạy ở các SQL analytics endpoint của workspace [S25]. Làm một lần, ngoài giờ ETL.
5. **Gold.** `GRANT SELECT` trên schema `gold`. Gold không có cột dữ liệu cá nhân ngay từ thiết kế.
6. **Fabric đọc S3.** Service principal cộng IAM role chỉ đọc (mục 5.1). Secret nằm trong connection, bản sao ở Key Vault để xoay.
7. **AWS đọc OneLake.** Role của Lambda export puller liên kết với một app Entra bằng IAM outbound identity federation, không có secret [S29], [S30].
8. **Pipeline.** Notebook chạy bằng workspace identity, là tính năng GA [S28], [S51]. Các activity dùng connection của Warehouse và Lakehouse chạy bằng một tài khoản Entra (mục 5.4).
9. **CV.** CV không vào Fabric. Nó chỉ nằm trong bộ nhớ Lambda trong một request. Chỉ dùng CV của chính mình hoặc CV giả.

```sql
-- mẫu, chưa chạy: đăng nhập bằng một tài khoản Viewer, qua SQL analytics endpoint ở user identity mode
SELECT job_key, title, city FROM silver.job_posting;   -- mong đợi: chạy được
SELECT * FROM silver.job_posting;                      -- mong đợi: lỗi, vì có cột bị chặn [S24]
```

**Đánh đổi**

- Hai hệ danh tính (IAM và Entra) và hai nơi đặt quyền trong Fabric (OneLake role và quyền SQL).
- Contributor thấy mọi cột, kể cả raw và Bronze. OneLake role không chặn được họ.
- Có một ngoại lệ: RLS đặt ở user identity mode được áp cho mọi người dùng, kể cả Admin, Member và Contributor [S25].
- Thiết kế chỉ dùng quyền cột, không dùng RLS, nên notebook và kỹ sư không bị ảnh hưởng.
- Không có bản tương đương LF-Tag đã kiểm. Cột dữ liệu cá nhân sẽ phải liệt kê tay trong role.
- Guardrails tier hỗ trợ tiếng Việt dùng cross-Region inference, nên nội dung CV có thể rời Region [S49]. Điều này không đổi so với thiết kế AWS.
- Trang region của Fabric không có dòng nào cho Việt Nam [S52]. Dữ liệu cá nhân trong tin tuyển dụng nằm ở nước ngoài. Luật dữ liệu cá nhân: chưa kiểm.

**Câu hỏi thiết kế**

- *OneLake security có chặn được mọi người không?* Không. Quyền cột chỉ áp cho Viewer và người được chia sẻ item. Admin, Member, Contributor có quyền ghi nên không bị chặn, trừ ngoại lệ RLS ở trên.
- *Vì sao đổi endpoint sang user identity mode?* Ở delegated mode, endpoint đọc OneLake bằng danh tính chủ item và chỉ xét quyền SQL. Khi đó OneLake role không có tác dụng với truy vấn T-SQL.

### 5.7 Bản xuất phục vụ: Gold quay về AWS cho agent

**Chức năng**

- Sau khi nạp Gold, pipeline xuất một bản trích không có dữ liệu cá nhân ra `Files/export`: các bảng agent cần ở dạng Parquet, và job documents.
- Lambda export puller chép bản xuất về S3. Athena cho agent chạy SQL chỉ đọc. Bedrock Knowledge Bases lập vector index từ job documents.

**Tại sao dùng**

Agent cần SQL chỉ đọc và một vector index. Gold đã chuyển sang Fabric, nên có hai cách.

| Tiêu chí | Agent nối thẳng Warehouse | Agent đọc bản sao trên S3 |
|---|---|---|
| Khi capacity pause | Truy vấn bị từ chối [S39], agent ngừng | Agent vẫn trả lời bằng bản mới nhất, có ghi ngày dữ liệu |
| Danh tính | Lambda sẽ cần token Entra cho mỗi request | Chỉ export puller cần, mỗi ngày một lần |
| Vector index | Vẫn sẽ phải đưa documents về S3 cho Knowledge Bases | Dùng chung một đường xuất |
| Độ mới | Ngay sau commit | Chậm tới một ngày, bằng nhịp ETL |

- Thiết kế chọn bản sao trên S3. Người tìm việc cần agent chạy cả khi capacity pause, còn dữ liệu vốn chỉ đổi mỗi ngày một lần.
- Chiều đẩy từ Fabric sang S3 bị loại: Copy activity ghi S3 chỉ nhận Access Key [S4], và S3 shortcut chỉ đọc [S1].
- Chiều kéo dùng được danh tính không secret: AWS cấp JWT ngắn hạn, Entra đổi lấy token [S29], [S30].

**Dùng như thế nào**

1. Copy activity đọc Warehouse bằng query và ghi Parquet vào `Files/export/_incoming/<pipeline RunId>/` [S31], [S62].
2. Notebook `nb_export` cấp `export_seq`, là số thứ tự tăng dần: số lớn nhất trong `_manifests` cộng 1. Nó đổi tên thư mục thành `export_seq=<n>/`.
3. Notebook ghi job documents từ bảng Silver Delta: một dòng JSON cho mỗi tin đang mở, gồm `job_key`, `content_hash` và nội dung đã che. Văn bản dài không đi qua endpoint.
4. Notebook liệt kê file, đếm dòng từng file, rồi ghi manifest sau cùng. Manifest đã tồn tại thì không ghi đè.
5. Vì sao không dùng `run_id` cuối làm tên: rebuild hoặc xuất lại làm nội dung đổi mà `run_id` cuối không đổi, và `run_id` không có thứ tự. Puller cần một thứ tự tăng.
6. Ngày không có run nào chờ, pipeline vẫn xuất. Bản xuất mới có cùng nội dung và một `export_seq` mới. Nhờ vậy báo động ở bước 12 chỉ kêu khi bản xuất không ra.
7. Bật IAM outbound identity federation cho AWS account. `GetWebIdentityToken` chỉ có ở STS endpoint theo Region, không có ở endpoint global [S30], [S63].
8. Cấp cho app Entra của puller quyền đọc Lakehouse và một OneLake role chỉ gồm thư mục `Files/export` [S24]. Quyền tối thiểu: chưa chạy.
9. EventBridge Scheduler gọi export puller trong khung giờ capacity bật. Puller chọn manifest có `export_seq` lớn nhất chưa có ở S3.
10. Puller chép file về `s3://<serving>/export_seq=<n>/`, so số dòng với manifest, rồi ghi manifest của S3 sau cùng.
11. Puller trỏ bảng Athena sang thư mục mới bằng một lệnh Glue `UpdateTable` [S45]. Nó ghi mỗi tin thành một object theo `job_key`, xoá tin đã đóng, rồi gọi sync của Knowledge Bases, vốn là incremental [S47].
12. CloudWatch báo động nếu tới giờ hẹn mà chưa có bản xuất mới. Một báo động này phủ mọi lỗi phía Fabric làm bản xuất không ra, kể cả capacity đang pause. Nó không phủ `nb_metric_check`, vì bước đó chạy sau khi xuất (mục 5.5).

```python
# mẫu, chưa chạy: export puller lấy token không cần secret
sts = boto3.client("sts", region_name=REGION,
                   endpoint_url=f"https://sts.{REGION}.amazonaws.com")   # endpoint theo Region [S63]
jwt = sts.get_web_identity_token(
    Audience=["api://AzureADTokenExchange"], SigningAlgorithm="RS256")["WebIdentityToken"]
token = requests.post(
    f"https://login.microsoftonline.com/{TENANT}/oauth2/v2.0/token",
    data={"grant_type": "client_credentials", "client_id": APP_ID,
          "client_assertion_type": "urn:ietf:params:oauth:client-assertion-type:jwt-bearer",
          "client_assertion": jwt,
          "scope": "https://storage.azure.com/.default"}).json()["access_token"]   # scope: chưa kiểm
base = f"https://onelake.dfs.fabric.microsoft.com/{WORKSPACE}/lh_jobmarket.lakehouse/Files/export"   # [S5]
```

**Đánh đổi**

- Thêm một bản sao của Gold và thêm một Lambda. Dữ liệu của agent chậm hơn Gold tới một ngày.
- OneLake từ chối đọc khi capacity pause [S6], nên puller sẽ phải chạy trong khung giờ bật.
- Job documents lấy từ Silver, còn bảng Parquet lấy từ Gold. Hai phần có thể lệch nhau một run. Tool `check_open` của agent che độ lệch này.
- Glue Data Catalog vẫn còn, nhưng chỉ cho vài bảng của bản sao phục vụ.
- Chuỗi JWT của AWS, token Entra, rồi OneLake API được ghép từ ba trang tài liệu. Chưa chạy.
- Egress từ Azure về AWS và phí đọc OneLake qua API: chưa định giá.

**Câu hỏi thiết kế**

- *Capacity pause thì agent ra sao?* Agent không chạm Fabric. Nó đọc Athena và Knowledge Bases trên AWS, nên vẫn trả lời, kèm ngày của bản dữ liệu.
- *Index và Gold lệch nhau thì sao?* Trước khi trả lời, tool `check_open` hỏi bản sao Gold xem tin còn mở không. Mỗi ngày so số tin mở với số document.

### 5.8 Triển khai phần Fabric: Git integration, fabric-cicd, variable library

**Chức năng**

- Đưa notebook, pipeline, định nghĩa Lakehouse, Warehouse, semantic model và báo cáo vào Git, rồi triển khai từ workspace dev sang workspace prod (dev and prod workspaces), cùng trên capacity F2.

**Tại sao dùng**

- CDK không tạo được item của Fabric. Phần AWS vẫn dùng CDK và GitHub Actions như cũ.
- fabric-cicd là thư viện Python triển khai item theo thư mục và theo môi trường. Trang CI/CD gọi nó là "the most widely adopted deployment tool" [S33].
- Deployment pipelines là lựa chọn bấm trên giao diện [S36]. Thiết kế chọn fabric-cicd vì GitHub Actions đã chạy CDK, nên chỉ cần một công cụ CI.

**Dùng như thế nào**

1. Nối workspace dev với repo GitHub bằng Git integration. GitHub bản cloud được hỗ trợ [S35].
2. Variable library giữ giá trị theo môi trường: URL bucket, RoleARN, id Lakehouse, giờ chạy. Pipeline, shortcut và notebook đọc được nó [S37]. Semantic model không nằm trong danh sách này, nên nó được trỏ lại ở bước 6.
3. Khi merge vào `main`, GitHub Actions đăng nhập Azure bằng OIDC [S32], rồi chạy fabric-cicd để triển khai sang workspace prod.
4. DDL của bảng Delta nằm trong notebook, dạng `CREATE TABLE IF NOT EXISTS`. Git chỉ theo dõi metadata của Lakehouse và shortcut [S34].
5. Capacity, workspace và connection tạo tay một lần. Terraform cho Fabric: chưa kiểm chữ GA.
6. Semantic model trỏ lại bằng `find_replace` trong một file tham số riêng, `parameter.model.yml`: SQL endpoint và id của `wh_gold` dev được thay bằng của prod. Biến `$items.Warehouse.wh_gold.$sqlendpoint` và `$items.Warehouse.wh_gold.$id` lấy giá trị ở workspace đích [S69].
7. Triển khai hai lượt. Lượt một gồm Warehouse và các item mà model cần. Rồi GitHub Actions chạy script DDL của Gold trên Warehouse. Lượt hai gồm semantic model, báo cáo và pipeline hằng ngày, kèm lại Warehouse vì biến `$items` chỉ nhận loại item nằm trong phạm vi triển khai [S69].
8. Vì sao hai lượt: mặc định fabric-cicd chỉ tạo vỏ Warehouse (shell only), không tạo bảng. Muốn đưa cả định nghĩa thì phải bật feature flag và có SQL project [S69]. Thiết kế dùng mặc định và chạy DDL riêng.
9. Vì sao file tham số chỉ dùng ở lượt hai: bộ lọc `item_type` phải nằm trong phạm vi triển khai, và file không hợp lệ thì triển khai không chạy [S69].

```python
# mẫu, chưa chạy: bước deploy trong GitHub Actions, theo tutorial [S33]
from fabric_cicd import FabricWorkspace, publish_all_items

target = FabricWorkspace(
    workspace_id=PROD_WORKSPACE_ID,
    environment="PROD",
    repository_directory="fabric",
    item_type_in_scope=SCOPE,
)
publish_all_items(target)
# lượt 1: SCOPE = ["VariableLibrary", "Warehouse", "Lakehouse", "Notebook"], rồi chạy DDL của Gold
# lượt 2: SCOPE = ["Warehouse", "SemanticModel", "Report", "DataPipeline"],
#         thêm đối số parameter_file_path="parameter.model.yml"
```

```yaml
# mẫu, chưa chạy: parameter.model.yml, trỏ semantic model sang wh_gold của workspace đích [S69]
find_replace:
  - find_value: "<SQL endpoint của wh_gold ở dev>"
    replace_value:
      PROD: "$items.Warehouse.wh_gold.$sqlendpoint"
    item_type: "SemanticModel"
  - find_value: "<id của wh_gold ở dev>"
    replace_value:
      PROD: "$items.Warehouse.wh_gold.$id"
    item_type: "SemanticModel"
```

- **Không dùng `semantic_model_binding`.** Khoá này nối model vào một connection sau khi triển khai [S69]. Thiết kế giữ SSO để `GRANT` được xét theo từng analyst. Một connection fixed identity sẽ làm mất điều đó. Đây là suy luận, chưa chạy.

**Đánh đổi**

- Hai công cụ triển khai cho hai cloud. Nhãn "all infrastructure as code" của thiết kế AWS không còn đúng cho phần Fabric.
- Semantic model trong Git còn preview [S35]. fabric-cicd có loại item `SemanticModel`, `Report` và `Warehouse` [S69]. Trang source control của Warehouse cũng có phần ghi preview [S64].
- Dữ liệu bảng không đi theo triển khai. Đổi schema sẽ phải có notebook migration riêng.
- fabric-cicd đăng nhập bằng OIDC từ GitHub Actions: chưa chạy.

**Câu hỏi thiết kế**

- *Git integration và deployment pipelines khác nhau thế nào?* Git integration đồng bộ một workspace với một nhánh Git. Deployment pipelines đẩy nội dung giữa các stage. Thiết kế dùng Git cho dev và fabric-cicd để đẩy sang prod.
- *Giá trị khác nhau giữa dev và prod để ở đâu?* Ở variable library, mỗi stage một bộ giá trị. Ngoại lệ là semantic model, dùng `parameter.model.yml`. Pipeline và shortcut đọc biến, nên không sửa code khi đổi môi trường.

## 6. Các phần giữ lại trên AWS và lý do

| Phần | Vì sao giữ |
|---|---|
| Lambda crawler, Step Functions crawl, EventBridge Scheduler | Crawl có nhịp 1 request mỗi giây sẽ trả CU cho thời gian chờ trên một capacity. User data functions dừng ở 240 giây [S53]. |
| S3 raw | File có versioning và lifecycle, thiết kế không bao giờ sửa. Versioning của OneLake: chưa kiểm. Crawl không phụ thuộc capacity. |
| Secrets Manager | Giữ khoá API của nguồn, ngay cạnh crawler. |
| Agent cho người tìm việc (Lambda, Bedrock, Guardrails) | Fabric data agent không nhận tiếng Việt và file CV [S23]. Agent dự kiến viết bằng LangGraph và LangChain [S66], chạy trên Lambda với Bedrock. Chi tiết ở mục 6.1. |
| Bedrock Knowledge Bases, S3 Vectors | Knowledge Bases trên S3 Vectors đã có trong thiết kế [S46]. Warehouse không có kiểu vector [S12]. |
| Athena | Đổi vai: không còn đọc Silver, mà cho agent chạy SQL chỉ đọc trên bản sao phục vụ. |
| IAM, KMS, CloudWatch, SNS, Budgets | Vẫn cần cho phần AWS. SNS nhận thêm báo động "không có bản xuất mới". |
| CDK, GitHub Actions | Vẫn triển khai phần AWS, không lưu khoá AWS. |

Luật thu thập không đổi: tôn trọng `robots.txt`, tối đa 1 request mỗi giây cho mỗi domain. Chưa nguồn nào được duyệt điều khoản.

### 6.1 Agent: human in the loop, interrupt và LangGraph

**Chức năng**

- Agent dừng ở ba điểm để người dùng quyết, rồi chạy tiếp từ chỗ đã dừng.
- Giữa lúc dừng và lúc trả lời không có tiến trình nào chờ. Trạng thái nằm trong một checkpoint có hạn dùng.

| Điểm dừng | Hỏi gì | Vì sao cần người |
|---|---|---|
| Router không chắc | Tìm tin, match CV hay hỏi số liệu? | Đoán sai nhãn thì cả luồng sai |
| Sau khi trích skill từ CV | Skill này đúng chưa, sửa gì không? | Trích sai thì điểm match sai |
| Trước khi nới bộ lọc do người dùng đặt | Không đủ tin, có hạ lương tối thiểu không? | Agent không tự đổi điều kiện người dùng đã nói |

Nới bộ lọc do agent tự thêm thì không hỏi.

```text
router          not sure         -> clarify (pause) -> one of the three labels
                match a CV       -> extract_skills -> confirm_skills (pause) -> search
                find jobs        -> search
                market question  -> SQL template -> verifier
search          enough jobs      -> check_open -> score (CV only) -> verifier
                too few, filter added by the agent  -> loosen it -> search
                too few, filter set by the user     -> approve_relax (pause)
                still too few after 2 retries       -> answer with the jobs found
approve_relax   approved         -> search
                refused          -> answer with the jobs found, filter unchanged
verifier        passed           -> answer
                failed twice     -> plain result list
```

**Tại sao dùng LangGraph**

- Luồng cần dừng, lưu và chạy tiếp. `interrupt()` lưu trạng thái bằng checkpointer và chờ. `Command(resume=...)` với cùng thread ID chạy tiếp [S66].
- LangGraph không bắt buộc dùng LangChain [S66]. LangChain ở đây chỉ nối model và tool.
- Bước đi vẫn do code quyết. Model chỉ phân loại, trích skill, viết lại câu tìm, chấm kết quả và viết lời giải thích.

**Dùng như thế nào**

1. Mỗi điểm dừng là một node riêng ở graph ngoài cùng, không nằm trong agent được gọi như tool. Khi resume, node chứa `interrupt` chạy lại từ đầu, và node cha gọi một subgraph cũng chạy lại từ đầu [S66]. Đặt lẫn thì mỗi câu trả lời phải gọi lại LLM.
2. Agent tìm việc không tự dừng. Nó trả về "cần nới bộ lọc", và orchestrator dừng ở node `approve_relax`.
3. CV đi vào bằng runtime context, vốn không nằm trong graph state [S68]. Checkpointer lưu cả graph state ở mỗi super-step [S67], nên CV nằm trong state thì sẽ bị lưu.
4. `extract_skills` đọc CV và chỉ ghi skill đã che vào state. `confirm_skills` là node khác, nên resume không cần CV nữa.
5. Dự kiến chạy với `durability="exit"`: chỉ ghi checkpoint khi graph kết thúc, lỗi, hoặc dừng để hỏi người [S67]. Trong bài kiểm, một điểm dừng ghi 4 dòng, còn chế độ mặc định ghi 24 dòng. Đổi lại, tiến trình chết giữa chừng thì chạy lại từ điểm dừng gần nhất, hoặc từ đầu nếu chưa có điểm dừng nào. Điều đó an toàn vì mọi tool chỉ đọc.
6. `thread_id` ghép từ mã người dùng trong token đăng nhập và mã câu hỏi. Mã người dùng không lấy từ thân request, nên không ai resume được câu hỏi của người khác. Mỗi câu hỏi một thread, vì state của thread cũ giữ lại cờ như "đã hỏi nới bộ lọc".
7. Câu trả lời mang theo id của điểm dừng. Code giữ chỗ trước bằng một lệnh ghi có điều kiện, rồi mới đọc state và so id với điểm dừng đang chờ. Không khớp thì không chạy bước nào, và trả lại câu hỏi đang chờ hoặc kết quả đã lưu.
8. Code so tuổi checkpoint với hạn 30 phút trước khi resume. Hết hạn thì bắt đầu lại. Không dựa vào TTL, vì DynamoDB xoá dòng hết hạn "within a few days" [S72].
9. Sau resume, `check_open` vẫn chạy trước khi trả lời, vì tin có thể đã đóng trong lúc chờ.
10. Số bước còn lại nằm trong state. `recursion_limit` của LangGraph tính theo từng lần chạy [S68], nên một mình nó không giới hạn được tổng số bước qua nhiều lần resume.
11. Trả lời xong thì gọi `delete_thread` ngay, không chờ TTL.

```python
# rút gọn từ script đã chạy trên máy với LangGraph 1.2.25, InMemorySaver, dữ liệu giả, không có LLM. Chưa chạy trên Lambda.
def extract_skills(state: State, runtime: Runtime[Ctx]):
    return {"skills": [w for w in ("python", "sql") if w in runtime.context.cv_text]}   # thay cho bước gọi model

def confirm_skills(state: State):
    return {"skills": interrupt({"ask": "skills ok?", "skills": state["skills"]})}

def resume(graph, cfg, interrupt_id, value, now=None, cv=""):
    snap = graph.get_state(cfg)
    if interrupt_id not in [i.id for i in snap.interrupts]:
        return "ignored"
    now = now or dt.datetime.now(dt.UTC)
    if now - dt.datetime.fromisoformat(snap.created_at) > PAUSE_TTL:
        return "expired"
    return graph.invoke(Command(resume={interrupt_id: value}), cfg, context=Ctx(cv), durability="exit")
```

**Lưu checkpoint ở đâu và thế nào**

| Quyết định | Chọn | Vì sao không chọn cách khác |
|---|---|---|
| Chỗ lưu | Một bảng DynamoDB, qua `DynamoDBSaver` của `langgraph-checkpoint-aws` [S71] | Bedrock AgentCore Memory bắt buộc thêm `actor_id` [S71]. Postgres thì phải nuôi một database để giữ vài KB |
| Ghi lúc nào | `durability="exit"` | Ghi mỗi bước lưu nhiều dữ liệu người dùng hơn, mà mọi tool chỉ đọc nên không cần phục hồi giữa chừng |
| Hai câu trả lời cùng lúc | Ghi có điều kiện kèm thời hạn giữ chỗ | Nếu chỉ so id thì cả hai cùng qua, và agent chạy hai lần |
| Giữ bao lâu | 30 phút | Skill có thể là dữ liệu cá nhân và luật chưa kiểm, nên giữ ngắn |

- **Thứ tự.** Giữ chỗ trước rồi mới đọc state. Đọc trước thì một câu trả lời cũ có thể đọc state, chờ hết hạn, rồi resume trên state đã cũ.
- **Thời hạn giữ chỗ (lease)** bằng timeout của Lambda cộng một khoảng cho lệch đồng hồ. Khi hết hạn thì tiến trình giữ chỗ đã dừng, nên một lần thử lại được nhận chỗ. Không có hạn thì một Lambda chết sau khi giữ chỗ sẽ khoá luôn câu trả lời. `delete_thread` không xoá dòng giữ chỗ; dòng đó chỉ có mã và hạn, và chờ TTL xoá.
- **Lambda chết sau khi ghi kết quả mà chưa gửi.** Người dùng gửi lại thì nhận kết quả đã lưu, nên kết quả nằm trong state cho tới khi `delete_thread`.
- **Một lần dừng** (đo trên bản giả lập) ghi 4 dòng, mọi dòng có `ttl`: một con trỏ, một dòng state, một dòng câu hỏi đang chờ, một dòng ghi bước nào đang chờ. Không cần đẩy sang S3, vì mức đẩy là trên 350 KB [S71].
- **Quyền.** Về DynamoDB, role của agent chỉ được đọc và ghi trên đúng bảng này. Bảng mã hoá bằng KMS và tắt sao lưu theo thời điểm, để dữ liệu đã xoá không còn trong bản sao lưu.
- **`thread_id`** dùng mã ẩn danh trong token, không dùng email.

```python
# rút gọn từ script đã chạy trên máy với langgraph-checkpoint-aws 1.3.0 và moto. Chưa chạy trên AWS.
def claim(ddb, thread_id, interrupt_id, now):
    try:
        ddb.put_item(
            TableName=TABLE,
            Item={
                "PK": {"S": f"REPLY_{thread_id}"},
                "SK": {"S": interrupt_id},
                "lease_until": {"N": str(now + LEASE)},
                "ttl": {"N": str(now + TTL)},
            },
            ConditionExpression="attribute_not_exists(PK) OR lease_until < :now",
            ExpressionAttributeValues={":now": {"N": str(now)}},
        )
    except ddb.exceptions.ConditionalCheckFailedException:
        return False
    return True

def reply(ddb, user_id, question_id, interrupt_id, value, now):
    cfg, g = t.config(user_id, question_id), graph()
    if not claim(ddb, f"{user_id}:{question_id}", interrupt_id, now):
        return "busy"
    out = t.resume(g, cfg, interrupt_id, value)
    if out != "ignored":
        return out
    snap = g.get_state(cfg)
    return snap.interrupts[0].value if snap.interrupts else snap.values or "gone"
```

| Trong checkpoint | Không có trong checkpoint |
|---|---|
| Câu hỏi đã che, nhãn router, bộ lọc, skill đã che, danh sách `job_key`, số bước còn lại, kết quả cho tới khi gửi xong | Nội dung CV và số điện thoại (đã kiểm). Tên và email (theo thiết kế, chưa kiểm) |

**Đánh đổi**

- Router hỏi lại trước khi trích skill thì người dùng phải gửi CV lần nữa kèm câu trả lời, vì CV không được giữ lại.
- Câu hỏi của người dùng cũng có thể chứa dữ liệu cá nhân. Phải che trước khi câu hỏi vào state.
- Skill của một người vẫn có thể là dữ liệu cá nhân. Luật chưa kiểm.
- Người trả lời sau 30 phút phải bắt đầu lại.
- Thêm một bảng và một quy tắc giữ chỗ phải kiểm.
- Agent có thêm đúng một quyền ghi, là ghi bảng checkpoint, gồm cả dòng giữ chỗ. Tool của agent vẫn chỉ đọc.

**Câu hỏi thiết kế**

- *Người dùng không bao giờ trả lời thì sao?* Không có gì chạy và không tốn compute. Checkpoint hết hạn, câu hỏi sau bắt đầu phiên mới.
- *Hai câu trả lời giống nhau tới cùng lúc?* Chỉ một câu giữ được chỗ. Câu kia nhận trạng thái bận và không chạy bước nào. Nếu Lambda giữ chỗ chết, người dùng gửi lại sau khi hết lease là được. Đã thử trên bản giả lập, hai câu chạy lần lượt.
- *Sao không tự hạ lương rồi báo lại?* Đó là điều kiện người dùng nói rõ. Kết quả sai điều kiện trông vẫn giống kết quả đúng.

## 7. Một tin tuyển dụng đi từ đầu đến cuối

Ví dụ với tin 123 của một nguồn, dữ liệu giả.

**Ngày 1, tin xuất hiện với nội dung A**

1. Bước 1 và 2: Scheduler khởi động crawl run `r1` cho nguồn. Step Functions gọi crawler.
2. Bước 3: crawler tải trang của tin 123, giữ nhịp 1 request mỗi giây.
3. Bước 4: crawler ghi phong bì vào `s3://<raw>/source=x/kind=detail/dt=.../run_id=r1/`. Manifest `source=x/_manifests/dt=.../run_id=r1.json` được ghi sau cùng.
4. Bước 5: 06:15, pipeline chạy. Capacity đã được resume lúc 06:00.
5. Bước 6: notebook Bronze thấy `r1` có manifest và chưa có trong ledger. Nó MERGE theo `source, url, fetched_at` và so số dòng với manifest.
6. Bước 7: notebook Silver parse, che số điện thoại trong mô tả, tính hash A. Tin 123 là khoá mới, nên MERGE chèn một bản hiện hành. Kiểm tra đạt. Ledger ghi `r1` với `expected_rows = 1`.
7. Bước 8: pipeline refresh endpoint. Lookup trả về `r1`. `gold.load_run` đếm được 1 dòng, MERGE fact, ghi ledger, COMMIT.
8. Bước 9: Copy xuất Parquet. Notebook cấp `export_seq = 1`, ghi document của tin 123, rồi ghi manifest.
9. Bước 10: export puller chép về S3, trỏ bảng Athena sang `export_seq=1`, đồng bộ documents, gọi sync Knowledge Bases.
10. Bước 11: analyst mở Power BI và thấy thêm một tin đang mở.
11. Bước 12: người tìm việc gửi CV và hỏi việc lương trên 30 triệu. Agent dừng để xác nhận skill. Tin 123 ghi lương 20 triệu và không tin nào đạt, nên agent dừng lần nữa và hỏi có hạ lương không.
12. Người dùng đồng ý. Agent tìm thấy tin 123 qua vector, và hỏi Athena xác nhận tin còn mở.

**Ngày 2, nội dung đổi thành B**

- Silver: hash khác A, `fetched_at` mới hơn. MERGE kết thúc bản A và chèn bản B hiện hành. Silver có 2 dòng.
- Gold: fact cập nhật đúng một dòng của tin 123. Document được ghi đè theo `job_key`.

**Chạy lại ngày 2, sau khi lần đầu đã xong**

- Bronze không thêm dòng. Bảng tạm của Silver rỗng. Lookup của Gold không trả về `r2`. Bản xuất mới có cùng nội dung và một `export_seq` mới.

**Ngày 3, nội dung về lại A**

- Dòng `end` khớp theo `job_key` và cờ hiện hành, nên kết thúc bản B. Dòng `open` chèn một bản A mới. Silver có 3 dòng, trong đó hai dòng cùng hash A.

**Ngày 6, tin vắng ở hai snapshot đủ liên tiếp**

- Lệnh đóng đặt `closed_at` cho bản hiện hành. Dòng đó vẫn là bản hiện hành. Fact có `is_open = 0`. Document bị xoá ở S3 và ở index.

**Ngày 8, tin xuất hiện lại**

- Bản hiện hành đang đóng, nên Silver mở một bản mới dù hash không đổi. Fact có `is_open = 1`, `first_seen` vẫn là ngày 1. Document được tạo lại.

**Capacity pause cả ngày 4**

- Crawl vẫn ghi S3. Agent vẫn trả lời bằng bản xuất của ngày 3. Ngày 5 pipeline nạp bù `r4` rồi `r5`, cũ trước.

## 8. Quy tắc CDC và idempotency, và nơi áp dụng

| # | Quy tắc | Thiết kế AWS cũ | Bây giờ | Kết quả |
|---|---|---|---|---|
| 1 | Raw là file có versioning, không bao giờ sửa, khoá `source, dt, run_id` | S3 | S3, không đổi | giữ |
| 2 | Manifest ghi sau cùng. ETL chỉ đọc run có manifest | Glue | Notebook Bronze, qua shortcut | giữ |
| 3 | Bronze MERGE theo `source, url, fetched_at` | Iceberg | Delta MERGE | giữ |
| 4 | Khử trùng nguồn, mỗi khoá một dòng trước MERGE | Glue | Notebook. Delta và T-SQL báo lỗi khi nhiều dòng nguồn khớp một dòng đích | giữ |
| 5 | Ghi nguồn MERGE ra bảng trước | Bảng tạm | Một bảng tạm cho mỗi run. CTAS trong transaction ở Warehouse | giữ |
| 6 | SCD2: đổi phiên bản trong một MERGE, khớp `job_key` và cờ hiện hành, không dùng cờ mở, không dùng hash | Iceberg MERGE | Delta MERGE với cột `op` | giữ |
| 7 | Chặn dữ liệu cũ bằng `fetched_at` | Glue | Điều kiện trong bảng tạm và trong MERGE | giữ |
| 8 | Đóng tin sau hai snapshot đủ hoặc 404. Đóng là một UPDATE, chỉ đặt `closed_at` | Glue | Notebook Silver | giữ |
| 9 | Thấy lại tin đã đóng thì mở bản mới | Glue | Notebook Silver | giữ |
| 10 | `run_ts` và `run_id` lấy từ workflow, không dùng giờ hiện tại | Step Functions | Lấy từ manifest raw | giữ |
| 11 | Run đang chờ, cũ trước | Step Functions | `ORDER BY run_ts` trong notebook và Lookup, ForEach Sequential | giữ |
| 12 | Ledger Bronze, Silver ghi sau cùng, commit riêng | Iceberg | Delta. Khoảng hở vẫn còn, MERGE idempotent che | giữ |
| 13 | Kiểm tra sau MERGE, trước ledger | Chưa có | Một dòng hiện hành mỗi khoá, không trùng `job_key, valid_from` | mới |
| 14 | Fact và ledger của Gold commit cùng transaction | Redshift | Stored procedure trong Warehouse | đổi engine |
| 15 | Gold nạp run có ở ledger Silver mà chưa có ở ledger Gold | Redshift đọc tại chỗ | Lookup, refresh endpoint, so số dòng trước COMMIT | đổi |
| 16 | At-least-once, chạy chồng | `ClientToken` của Data API | Xung đột cấp bảng tự rollback. Pipeline thử lại. Ledger ghi bằng MERGE theo `run_id` | đổi |
| 17 | Rebuild một nguồn | Iceberg | `replaceWhere` ở Silver, nạp lại nguồn ở Gold trong một transaction. Chưa chạy | giữ |
| 18 | Index là một đích của ledger: upsert theo job key, xoá khi đóng | Glue ETL | Manifest của bản xuất, export puller chạy lại được theo `export_seq` | đổi |
| 19 | Bảo trì bảng | Glue table optimizer | Notebook OPTIMIZE và VACUUM, ngoài giờ ETL | đổi |

Thiết kế là at-least-once với ghi idempotent. Nó chỉ hứa cho việc chạy lại cùng một raw run, khi các lần chạy không chồng nhau. Crawl chạy lại ở giờ khác vẫn tạo một bản raw mới và một dòng Bronze mới.

Giới hạn của thiết kế:

- Hai run chạy chồng được phát hiện, không được ngăn. Sửa bằng rebuild nguồn từ Bronze.
- Dữ liệu cũ về muộn không tự chen vào lịch sử Silver. Muốn chen thì rebuild nguồn đó từ Bronze.
- API chỉ lọc theo thời gian không cho thấy tin bị xoá, nên cần đối soát toàn bộ định kỳ.
- MERGE của Delta và T-SQL chưa chạy thật. Logic mới chạy bằng DuckDB.

## 9. Chi phí

Giá lấy từ Azure Retail Prices API ngày 2026-12-03, region Southeast Asia: 0,22 USD mỗi CU-giờ [S41]. F2 là 2 CU, là capacity provisioned nhỏ nhất [S40]. Mọi số dưới đây là ước tính từ bảng giá, không phải số đo.

Dòng 1 và 4 tính một tháng 730 giờ. Dòng 2 và 3 tính một tháng 30 ngày.

| # | Khoản | Phép tính | USD mỗi tháng |
|---|---|---|---|
| 1 | F2 bật liên tục | 2 × 0,22 × 730 | 321,20 |
| 2 | F2 bật 12 giờ mỗi ngày (06:00 đến 18:00), 30 ngày | 2 × 0,22 × 12 × 30 | 158,40 |
| 3 | F2 bật 2 giờ mỗi ngày, 30 ngày, chỉ đủ cho ETL và puller | 2 × 0,22 × 2 × 30 | 26,40 |
| 4 | F2 reservation 1 năm, bật liên tục | 1.146 × 2 ÷ 12. Đơn vị của dòng giá này: chưa kiểm | 191,00 |
| 5 | Phần dùng chưa trừ hết khi pause, mức trần | 55,4 CU-giờ × 0,22, xem bên dưới | tới 12,19 |
| 6 | OneLake, 5 GB hot | 5 × 0,025 | 0,13 |
| 7 | Egress AWS khi Fabric đọc raw | 1 đến 2 GB × 0,12 [S42] | 0,12 đến 0,24 |
| 8 | Thiết kế AWS thuần, để so sánh | Ước tính riêng của thiết kế đó | 19 đến 24 |

- **Dòng 5, Spark.** Giả định chạy 13 phút mỗi ngày trên driver và một executor Medium, tức 16 vCore hay 8 CU: 8 × 13 ÷ 60 × 30 = 52,0 CU-giờ [S58]. Chưa gồm `nb_metric_check`.
- **Dòng 5, pipeline.** Giả định 20 activity run mỗi ngày: 20 × 0,0056 × 30 = 3,4 CU-giờ [S58].
- **Dòng 5, ý nghĩa.** Khi pause, phần dùng đã được chia đều mà chưa trừ hết bị cộng vào hoá đơn [S38]. Mức 12,19 USD là trần.
- **Kế hoạch pause.** Một Azure Automation runbook resume capacity lúc 06:00 và pause lúc 18:00 [S38]. Pipeline chạy 06:15, export puller chạy 07:30.
- **Khi pause thì hỏng gì.** Power BI, SQL analytics endpoint, Warehouse và mọi thao tác OneLake bị từ chối [S39], [S6]. Truy vấn đang chạy bị huỷ, transaction đang mở bị rollback.
- **Khi pause thì cái gì vẫn chạy.** Crawl và S3. Agent của người tìm việc, bằng bản sao phục vụ mới nhất.
- **Overage.** Capacity overage bật mặc định và tính gấp ba giá pay-as-you-go [S57], tức 0,66 USD mỗi CU-giờ ở Southeast Asia [S41]. Cần tắt khi tạo capacity.
- **Phần AWS còn lại.** Crawl và S3 khoảng 1 đến 1,5 USD. LLM của agent 0,1 đến 3,3 USD. Hai số này là ước tính của thiết kế AWS, không tính lại ở đây.
- **So với thiết kế AWS thuần.** Dòng 2 đắt hơn khoảng 7 đến 8 lần. Dòng 1 đắt hơn khoảng 13 đến 17 lần.

Chưa định giá được:

- Compute của Warehouse cho MERGE Gold và truy vấn của analyst. Truy vấn Direct Lake.
- Power BI Pro theo đầu người. Key Vault. Azure Automation.
- Phí đọc OneLake qua API của export puller, và egress từ Azure.
- Athena, S3 Vectors, Bedrock Knowledge Bases, DynamoDB, Lambda export puller.
- Mức miễn phí egress của AWS.

## 10. Đã kiểm gì và chưa kiểm gì

### Đã kiểm bằng DuckDB

Các quy tắc MERGE của Silver và nạp Gold đã được kiểm bằng DuckDB với dữ liệu giả. Bản Delta và bản T-SQL chưa chạy.

Bài kiểm là một script Python dùng DuckDB 2.0.1. Nó viết lại đúng logic ở mục 5.2 và 5.3 bằng cú pháp DuckDB: bảng tạm theo run, MERGE có cột `op`, UPDATE đóng tin, kiểm tra sau MERGE, ledger ghi sau cùng, và nạp Gold trong một transaction có so số dòng. Chạy 20 lần, cả 20 lần đạt 15 trên 15 ca.

| # | Ca | Kết quả mong đợi |
|---|---|---|
| 1 | Tin mới | Một bản hiện hành, fact đang mở, `first_seen` là ngày 1 |
| 2 | A sang B | A kết thúc, B hiện hành, fact vẫn một dòng |
| 3 | A, B, A | Ba phiên bản, hai phiên bản cùng hash A, một bản hiện hành |
| 4 | Chạy lại cùng run | Không đổi gì, `expected_rows` như cũ, Gold không còn run chờ |
| 5 | Chạy lại run cũ sau run mới | Không đổi gì |
| 6 | Đóng hai lần | Chỉ `closed_at` được đặt, dòng vẫn hiện hành, lần hai không đổi gì |
| 7 | Lần tải cũ về sau khi đã đóng | Không mở lại, run có 0 dòng |
| 8 | Thấy lại tin với cùng hash | Một bản hiện hành mới, fact mở lại, `first_seen` vẫn là ngày 1 |
| 9 | Chạy lại lệnh đóng cũ sau khi mở lại | Bản mới không bị đóng |
| 10 | Nạp bù `r4` rồi `r5` | Gold nạp cũ trước, `first_seen` là phiên bản đầu |
| 11 | Chết sau MERGE, trước ledger, rồi chạy lại | Gold không thấy run. Lần chạy lại ghi `expected_rows` là 1, không phải 0 |
| 12 | Gold lỡ một run | Hôm sau hiệu hai ledger trả về run đó trước, cả hai run đều nạp |
| 13 | Sai số dòng, kể cả khi không thấy dòng nào | Nạp lỗi. Fact và ledger không đổi, bảng tạm không còn. Số đúng thì nạp được |
| 14 | Chạy chồng giống hệt | Cùng bảng tạm MERGE hai lần, vẫn một phiên bản |
| 15 | Chạy chồng lệch | Xuất hiện dòng hiện hành thứ hai. Kiểm tra báo lỗi, không có dòng ledger, Gold không nạp run |

Bài kiểm không phủ: Delta, T-SQL, SQL analytics endpoint, xung đột ghi thật giữa hai phiên, rebuild, cột `first_seen_date`, và bản xuất.

### Đã kiểm bằng LangGraph trên máy

Một script Python, chưa đưa vào repo này, dùng LangGraph 1.2.25, `InMemorySaver`, dữ liệu giả và hàm thay cho LLM. Nó đạt 15 trên 15 phép kiểm:

- Dừng được ở ba điểm. Người dùng sửa được skill. Từ chối nới bộ lọc thì bộ lọc giữ nguyên và không lặp.
- Resume không trích skill lại và không cần CV.
- Phiên của người khác, câu trả lời gửi lần hai và điểm dừng hết hạn đều bị từ chối.
- Trạng thái đã lưu không chứa nội dung CV hay số điện thoại. Phép đối chứng đặt CV vào graph state thì CV bị lưu thật.

Bài kiểm không phủ:

- LLM thật, Lambda, DynamoDB thật, tìm kiếm thật, `check_open`, verifier, việc che dữ liệu cá nhân.
- Rẽ nhánh theo từng nhãn, bộ lọc do agent tự thêm, giới hạn 2 lần tìm lại, số bước còn lại trong state.
- Agent được gọi như tool hoặc subgraph, mã người dùng lấy từ token, hai câu trả lời cùng lúc.

### Đã kiểm lưu checkpoint trên DynamoDB giả lập

Một script Python, chưa đưa vào repo này, dùng `langgraph-checkpoint-aws` 1.3.0 và moto 5.2.6. Nó đạt 15 trên 15 phép kiểm:

- Một điểm dừng ghi 4 dòng, mọi dòng có `ttl`, không có nội dung CV hay số điện thoại. Chế độ mặc định ghi 24 dòng.
- Một graph và một saver mới vẫn resume được, không trích skill lại.
- Trong lease, câu trả lời thứ hai nhận trạng thái bận. Sau lease, câu trả lời cũ nhận câu hỏi đang chờ và không chạy bước nào.
- Tiến trình giữ chỗ chết thì sau lease gửi lại là chạy tiếp. Kết quả đã lưu mà chưa gửi thì gửi lại là nhận được. Câu hỏi khác không bị chặn.
- `delete_thread` không để lại dòng checkpoint nào. Câu trả lời gửi sau đó không tìm thấy gì.

Moto không chứng minh: quyền IAM, KMS, độ trễ, chi phí, việc xoá theo TTL, và hai câu trả lời chạy song song thật.

### Đã kiểm SQL của bảng chỉ số

Năm SQL template ở mục 5.5 được một script Python, chưa đưa vào repo này, lấy thẳng từ tài liệu và chạy bằng DuckDB trên dữ liệu giả. Kết quả khớp giá trị tính riêng bằng Python, kể cả khi không có tin nào đang mở. DAX chưa chạy, và Athena chưa chạy.

### Chưa kiểm

1. Mọi hành vi thật trên Fabric và trên AWS. Chưa lệnh nào chạy ở đó. Tất cả lấy từ tài liệu.
2. Credential của S3 shortcut. Trang tạo shortcut chỉ nêu khoá của IAM user [S1], trang tích hợp Entra nêu service principal với RoleARN [S2]. Chưa chạy để biết trang nào đúng với hiện tại.
3. Cài đặt concurrency của pipeline. Trang `pipeline-concurrency` trả 404.
4. Lịch pipeline có chạy bù sau khi capacity resume không, và lịch có bắn trùng không.
5. Đường nối "khi lỗi" giữa hai activity, và việc lồng If Condition trong ForEach.
6. Tài khoản Entra sở hữu connection của Warehouse và Lakehouse: cách giữ mật khẩu, MFA và hạn token.
7. Chuỗi danh tính của export puller: JWT của AWS, token Entra, quyền đọc `Files/export`. Scope của token và quyền tối thiểu trên OneLake.
8. `GRANT` cho nhóm Entra trong Warehouse. `TRY...CATCH` và `THROW` có ghi áp dụng cho Warehouse [S65], nhưng chưa chạy.
9. Truy vấn chéo sang Lakehouse bên trong transaction có cùng snapshot ở mọi lệnh không. Thiết kế dùng một CTAS để không phụ thuộc điều này.
10. Độ trễ công bố Delta log của Warehouse, tức là độ trễ của Direct Lake sau khi Gold commit.
11. `replaceWhere` và tên mức cô lập của Delta trong Fabric Spark.
12. Spark connector cho Warehouse ghi là chỉ hỗ trợ đăng nhập tương tác [S48]. Vì vậy thiết kế không dùng nó. Trang có thể đã cũ.
13. Connection S3 của shortcut có dùng được Azure Key Vault reference không.
14. Giá reservation: đơn vị của API ghi "1 Hour", còn 1.146 được đọc là giá một CU cho một năm.
15. Tenant cá nhân có được trial không, và trial có tạo được hai tài khoản để thử OneLake role không.
16. Nguồn Việt Nam có tải được từ IP của AWS không. Chưa trang tuyển dụng nào được tải.
17. Luật dữ liệu cá nhân áp thế nào cho dữ liệu lưu ở Singapore và cho CV gửi vào một LLM.
18. Chất lượng tìm kiếm tiếng Việt của model embedding.
19. Checkpointer trên DynamoDB thật: quyền IAM, KMS, độ trễ, chi phí, và thời gian khởi động lạnh của Lambda khi có LangGraph. Thời hạn giữ của sao lưu theo thời điểm trên DynamoDB: chưa mở tài liệu.
20. Việc che tên và liên hệ trong câu hỏi trước khi câu hỏi vào graph state.
21. Semantic model: chưa dựng, chưa measure nào chạy. Cú pháp trỏ lại và hai lượt triển khai lấy từ tài liệu và mã nguồn fabric-cicd, chưa chạy. Cách GitHub Actions đăng nhập để chạy DDL trên Warehouse, `IF OBJECT_ID` và việc tạo lại procedure: chưa kiểm.
22. `evaluate_dax` trong một notebook chạy bằng workspace identity, và lượng CU nó dùng trên F2.

## 11. Lab 1 ngày trên Fabric trial

Mục tiêu: chạy thật ba phần trên Fabric với dữ liệu giả, để các phần đó đổi từ "designed" sang "prototyped". Trial dài 60 ngày, là F4 hoặc F64, không có data agent [S44]. Lab không cần AWS: file giả được tải thẳng lên `Files/raw`.

Tenant Entra mới tạo có thể không được trial, hoặc chỉ được F4 [S44]. Khi đó dùng một F2 trả theo giờ rồi pause ngay sau lab: 2 × 0,22 × 8 giờ là 3,52 USD theo bảng giá.

**Chuẩn bị, 30 phút**

1. Bật trial, tạo workspace `jm-lab`, Lakehouse `lh_jobmarket` có schema, Warehouse `wh_gold`.
2. Tạo dữ liệu giả cho tin 123 theo bảng sự kiện dưới đây. Mỗi sự kiện là một thư mục `run_id` có manifest.

| # | Sự kiện | Silver sau sự kiện |
|---|---|---|
| 1 | Ngày 1, tin 123 có hash A | 1 bản: A hiện hành |
| 2 | Ngày 2, hash đổi thành B | 2 bản: A kết thúc ở ngày 2, B hiện hành |
| 3 | Chạy lại ngày 2 | Không đổi |
| 4 | Chạy lại ngày 1 sau ngày 2 | Không đổi |
| 5 | Đóng ở ngày 6, rồi đóng lần nữa | Không đổi sau lần đầu |
| 6 | Chạy lại lần tải của ngày 4 sau khi đóng | Không mở lại |
| 7 | Ngày 8 thấy lại, cùng hash B | 3 bản: bản mới hiện hành từ ngày 8 |
| 8 | Chạy lại lệnh đóng của ngày 6 | Bản của ngày 8 không bị đóng |

**Phần A, 2,5 giờ: SCD2 bằng Delta MERGE**

1. Viết `nb_bronze` và `nb_silver` theo mẫu ở mục 5.1 và 5.2.
2. Chạy lần lượt 8 sự kiện trong bảng. Thêm ca A, B, A.
3. Thử ca chạy chồng lệch: lập bảng tạm cho một run, chạy trọn một run mới hơn, rồi mới MERGE bảng tạm cũ.

Kiểm chứng:

```sql
-- mẫu, chưa chạy: mỗi job_key có đúng một dòng hiện hành; phải trả 0 dòng
SELECT job_key FROM silver.job_posting
GROUP BY job_key HAVING SUM(CASE WHEN is_current THEN 1 ELSE 0 END) <> 1;
-- mẫu, chưa chạy: khoá thật không trùng; phải trả 0 dòng
SELECT job_key, valid_from FROM silver.job_posting GROUP BY job_key, valid_from HAVING COUNT(*) > 1;
```

- Số phiên bản sau mỗi sự kiện khớp cột bên phải của bảng.
- Ở ca chạy chồng lệch, query thứ nhất trả về tin đó, và notebook dừng trước khi ghi ledger.
- Phần này đổi sang "prototyped" khi đạt: "Prototyped the SCD Type 2 MERGE on Delta in a Fabric Lakehouse with fake data."

**Phần B, 2 giờ: nạp Gold có ledger trong một transaction**

1. Refresh SQL analytics endpoint của Lakehouse trước, để Warehouse thấy dữ liệu Silver của phần A.
2. Tạo `gold.fact_job_posting`, `gold.dim_date`, `gold.load_ledger` và procedure `gold.load_run` theo mẫu ở mục 5.3.
3. Gọi procedure cho run 1 với số dòng đúng. Gọi lại lần hai.
4. Gọi cho run 2 với số dòng cố ý sai.
5. Chèn tạm một lệnh gây lỗi, ví dụ `SELECT 1/0`, vào giữa hai lệnh MERGE rồi gọi procedure. Sau đó bỏ lệnh đó đi.
6. Thử chạy chồng: ở cửa sổ một, `BEGIN TRAN` và cập nhật một dòng fact, chưa COMMIT. Ở cửa sổ hai, gọi `gold.load_run` cho một run khác. Rồi COMMIT cửa sổ một.

Kiểm chứng:

- Lần gọi thứ hai không đổi số dòng của fact và ledger.
- Lần gọi sai số dòng báo lỗi. Sau đó fact, ledger không đổi và `gold.stg_run` không tồn tại.
- Sau lỗi cố ý ở bước 5, fact không có thay đổi nào của run đó và ledger không có dòng của run. Điều này chứng minh rollback.
- Ở bước 6, một bên nhận lỗi xung đột. Tài liệu nêu lỗi 24556 hoặc 24706 [S11]. Lỗi nào xuất hiện, và ở bên nào: chưa kiểm, ghi lại khi làm.
- Phần này đổi sang "prototyped" khi đạt: "Prototyped a transactional Gold load with a run ledger in Fabric Warehouse."

**Phần C, 2 giờ: pipeline và Direct Lake**

1. Tạo `pl_daily_etl` gồm notebook, Refresh SQL analytics endpoint, Lookup, ForEach Sequential gọi procedure.
2. Bấm chạy. Chờ lần chạy đó xong hẳn rồi mới bấm chạy lần hai. Chạy chồng là một phép thử khác, đã làm ở phần A.
3. Đặt một lịch và chờ nó chạy một lần.
4. Tạo Direct Lake semantic model trên `wh_gold` và một trang báo cáo có measure `Open postings`.
5. Nạp thêm một run rồi mở lại báo cáo.

Kiểm chứng:

- Lần chạy thứ hai của pipeline kết thúc thành công mà không thêm dòng nào ở Bronze, Silver, Gold.
- `EVALUATE TABLETRAITS()` cho `DirectLakeFallbackInfo` là `None` ở mọi bảng, tức là không rơi về DirectQuery [S22].
- Số trên báo cáo đổi sau run mới mà không có bước import dữ liệu.
- Phần này đổi sang "prototyped" khi đạt: "Prototyped the daily pipeline and a Direct Lake report on a Fabric trial."

**Nếu còn giờ: OneLake role**

- Cần một tài khoản thứ hai làm Viewer. Tạo role bỏ một cột, xoá `DefaultReader`, đổi endpoint sang user identity mode, rồi chạy hai query ở mục 5.6.

**Sau lab, 1 giờ**

- Lưu notebook, SQL và ảnh chụp kết quả kiểm chứng vào repo.
- Chỉ đổi chữ "designed" thành "prototyped" cho đúng phần đã chạy. S3 shortcut, export puller, OneLake security và chi phí vẫn là "designed".
- Không ghi số đo thời gian chạy hay chi phí từ trial vào README.

## 12. Nguồn

`LEARN` là `https://learn.microsoft.com/en-us`. Ngày trong ngoặc là `ms.date` của trang. Mọi trang dưới đây được mở ngày 2026-12-03, trừ S69 tới S72 ngày 2026-12-04.

- S1: LEARN/fabric/onelake/create-s3-shortcut (2024-07-25), không nhãn
- S2: LEARN/fabric/onelake/amazon-storage-shortcut-entra-integration (2025-07-10), không nhãn
- S3: LEARN/fabric/onelake/onelake-shortcuts (2026-11-05), không nhãn
- S4: LEARN/fabric/data-factory/connector-amazon-s3-overview và LEARN/fabric/data-factory/connector-amazon-s3 (2026-11-04). Dataflow Gen2: preview
- S5: LEARN/fabric/onelake/onelake-access-api (2026-05-18), không nhãn
- S6: LEARN/fabric/onelake/onelake-consumption (2026-09-21), không nhãn
- S7: LEARN/fabric/data-factory/pipeline-runs (2026-09-21). Interval schedule và run conditions: preview
- S8: LEARN/fabric/data-factory/foreach-activity (2026-06-19), không nhãn
- S9: LEARN/fabric/data-engineering/notebook-public-api (2026-04-24), không nhãn
- S10: LEARN/rest/api/fabric/core/job-scheduler/run-on-demand-item-job, không nhãn
- S11: LEARN/fabric/data-warehouse/transactions (2026-06-03), không nhãn
- S12: LEARN/fabric/data-warehouse/tsql-surface-area (2026-09-16), MERGE là GA
- S13: LEARN/fabric/fundamentals/decision-guide-lakehouse-warehouse (2026-09-14), không nhãn
- S14: LEARN/fabric/data-engineering/lakehouse-and-delta-tables (2026-03-01), không nhãn
- S15: LEARN/fabric/data-engineering/runtime (2026-10-22), Runtime 2.0 là GA
- S16: https://docs.delta.io/latest/delta-batch.html và https://docs.delta.io/latest/delta-update.html
- S17: LEARN/fabric/data-engineering/lakehouse-table-maintenance (2026-03-27). Lakehouse Maintenance activity: preview
- S18: https://docs.delta.io/latest/concurrency-control.html
- S19: LEARN/fabric/data-factory/refresh-sql-endpoint-activity (2026-09-03) và LEARN/fabric/data-engineering/sql-analytics-endpoint-metadata-sync (2026-11-09), không nhãn
- S20: LEARN/fabric/data-factory/activity-retries (2026-08-14). Retry conditions: preview
- S21: LEARN/fabric/fundamentals/direct-lake-overview (2026-09-02), không nhãn
- S22: LEARN/fabric/fundamentals/direct-lake-how-it-works (2025-09-22), không nhãn
- S23: LEARN/fabric/data-science/concept-data-agent (2026-05-11), GA
- S24: LEARN/fabric/onelake/security/get-started-onelake-security (2026-08-28) và LEARN/fabric/onelake/security/table-column-row-security (2026-08-19), GA theo engine
- S25: LEARN/fabric/onelake/sql-analytics-endpoint-onelake-security (2026-07-22), không nhãn
- S26: LEARN/fabric/onelake/onelake-shortcut-security (2026-07-31), không nhãn
- S27: LEARN/fabric/data-warehouse/sql-granular-permissions (2026-06-25), không nhãn
- S28: LEARN/fabric/data-factory/notebook-activity (2025-06-16), không nhãn
- S29: LEARN/entra/workload-id/workload-identity-federation (2025-04-09), không nhãn
- S30: https://docs.aws.amazon.com/IAM/latest/UserGuide/id_roles_providers_outbound.html và https://docs.aws.amazon.com/STS/latest/APIReference/API_GetWebIdentityToken.html
- S31: LEARN/fabric/data-factory/connector-data-warehouse-copy-activity (2026-02-13) và LEARN/fabric/data-factory/connector-lakehouse-copy-activity (2026-04-30), không nhãn
- S32: LEARN/azure/developer/github/connect-from-azure-openid-connect (2024-07-01), không nhãn
- S33: LEARN/fabric/cicd/cicd-overview (2026-10-25) và LEARN/fabric/cicd/tutorial-end-to-end-automation (2026-07-23), không nhãn
- S34: LEARN/fabric/data-engineering/lakehouse-git-deployment-pipelines (2026-10-13), không nhãn
- S35: LEARN/fabric/cicd/git-integration/intro-to-git-integration (2026-11-24). Semantic model: preview
- S36: LEARN/fabric/cicd/deployment-pipelines/intro-to-deployment-pipelines (2026-11-24). Một số item: preview
- S37: LEARN/fabric/cicd/variable-library/variable-library-overview (2026-11-25), không nhãn
- S38: LEARN/fabric/enterprise/pause-resume (2026-04-20) và LEARN/fabric/enterprise/monitor-paused-capacity (2025-06-19), không nhãn
- S39: LEARN/fabric/data-warehouse/pause-resume (2025-04-06), không nhãn
- S40: LEARN/fabric/enterprise/licenses (2026-06-15), không nhãn
- S41: https://prices.azure.com/api/retail/prices với bộ lọc `serviceName eq 'Microsoft Fabric'`, region `southeastasia`
- S42: https://pricing.us-east-1.amazonaws.com/offers/v1.0/aws/AWSDataTransfer/current/ap-southeast-1/index.json (bản công bố 2026-11-19)
- S43: LEARN/fabric/data-warehouse/query-delta-lake-logs (2025-04-06), không nhãn
- S44: LEARN/fabric/fundamentals/fabric-trial (2026-11-26), không nhãn
- S45: https://docs.aws.amazon.com/glue/latest/webapi/API_UpdateTable.html và https://docs.aws.amazon.com/athena/latest/ug/what-is.html
- S46: https://docs.aws.amazon.com/AmazonS3/latest/userguide/s3-vectors-bedrock-kb.html
- S47: https://docs.aws.amazon.com/bedrock/latest/userguide/kb-data-source-sync-ingest.html
- S48: LEARN/fabric/data-engineering/spark-data-warehouse-connector (2025-04-11), không nhãn
- S49: https://docs.aws.amazon.com/bedrock/latest/userguide/guardrails-supported-languages.html và https://docs.aws.amazon.com/bedrock/latest/userguide/guardrails-tiers.html
- S50: LEARN/fabric/data-warehouse/sql-analytics-endpoint-performance (2026-08-07), không nhãn
- S51: LEARN/fabric/security/workspace-identity (2026-09-16), GA
- S52: LEARN/fabric/admin/region-availability (2026-11-03), không nhãn
- S53: LEARN/fabric/data-engineering/user-data-functions/user-data-functions-service-limits (2026-01-21), không nhãn
- S54: LEARN/fabric/data-factory/lookup-activity (2026-01-20), không nhãn
- S55: LEARN/fabric/data-factory/connector-data-warehouse-overview và LEARN/fabric/data-factory/connector-lakehouse-overview (2025-07-09), không nhãn
- S56: LEARN/fabric/data-warehouse/data-types (2026-12-01), không nhãn
- S57: LEARN/fabric/enterprise/capacity-overage-overview (2026-08-26), không nhãn
- S58: LEARN/fabric/data-factory/pricing-pipelines (2026-06-19), LEARN/fabric/enterprise/fabric-operations (2026-10-23) và LEARN/fabric/data-engineering/spark-compute (2026-03-05), không nhãn
- S59: LEARN/fabric/data-factory/if-condition-activity (2024-12-18) và LEARN/fabric/data-factory/fail-activity (2025-08-13), không nhãn
- S60: LEARN/fabric/onelake/onelake-iceberg-tables (2026-07-30), không nhãn
- S61: LEARN/fabric/data-engineering/materialized-lake-views/overview-materialized-lake-view (2026-09-30). PySpark authoring: preview
- S62: LEARN/fabric/data-factory/expression-language (2024-12-18), không nhãn
- S63: https://docs.aws.amazon.com/IAM/latest/UserGuide/id_roles_providers_outbound_getting_started.html
- S64: LEARN/fabric/data-warehouse/source-control (2026-07-30), có phần preview
- S65: LEARN/sql/t-sql/language-elements/try-catch-transact-sql và LEARN/sql/t-sql/language-elements/throw-transact-sql (áp dụng cho Warehouse in Microsoft Fabric), LEARN/sql/t-sql/statements/set-xact-abort-transact-sql (không nêu Warehouse, mặc định OFF)
- S66: https://docs.langchain.com/oss/python/langgraph/interrupts và https://docs.langchain.com/oss/python/langgraph/overview
- S67: https://docs.langchain.com/oss/python/langgraph/checkpointers
- S68: https://docs.langchain.com/oss/python/langgraph/graph-api
- S69: https://github.com/microsoft/fabric-cicd, nhánh main: docs/how_to/parameterization.md, src/fabric_cicd/constants.py, src/fabric_cicd/fabric_workspace.py và src/fabric_cicd/_items/_warehouse.py (bản PyPI mới nhất là 1.5.0)
- S70: LEARN/fabric/data-science/read-write-power-bi-python (2025-09-25), không nhãn
- S71: https://pypi.org/project/langgraph-checkpoint-aws/ (README bản 1.3.0)
- S72: https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/TTL.html
