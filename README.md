# Building Data Pipelines with Airflow

โค้ดประกอบคลาส 2 วัน ใช้ **Apache Airflow 3.4.1** (LocalExecutor) บน Docker Compose และข้อมูล NYC Yellow Cab เดือน ม.ค. 2021 (1,369,765 แถว)

## เริ่มบน GitHub Codespaces (แนะนำ)

1. กด **Code > Codespaces > ... > New with options** แล้วเลือกเครื่อง RAM 8 GB ขึ้นไป
2. รอจนขั้นเตรียมเครื่องเสร็จ (สร้าง `.env` และดาวน์โหลด image ให้อัตโนมัติ)
3. เปิด Airflow ใน terminal

   ```bash
   docker compose up airflow-init
   docker compose up -d
   docker compose ps        # ทุก service ต้องเป็น healthy
   ```

4. เปิดแท็บ **PORTS** กดลิงก์ของ port 8080 แล้วล็อกอินด้วย `airflow` / `airflow`

อย่าสร้างไฟล์ `.env` ทับของเดิม เพราะในนั้นมี URL ของ Codespace (`AIRFLOW__API__BASE_URL`) ที่หน้าล็อกอินต้องใช้ ถ้าเผลอทับไป ให้ทำตาม [แก้ปัญหา](#แก้ปัญหา)

## เริ่มบนเครื่องตัวเอง

ต้องมี Docker Compose 2.24 ขึ้นไป และแบ่ง RAM ให้ Docker อย่างน้อย 4 GB (บน Windows ให้รันใน WSL2)

```bash
bash scripts/setup.sh       # สร้างโฟลเดอร์และ .env
docker compose up airflow-init
docker compose up -d
```

เปิด <http://localhost:8080> แล้วล็อกอินด้วย `airflow` / `airflow`

## มีอะไรใน repo

| ไฟล์ | หน้าที่ |
| --- | --- |
| `docker-compose.yaml` | อิงจาก [ไฟล์ทางการของ 3.4.1](https://airflow.apache.org/docs/apache-airflow/3.4.1/docker-compose.yaml) ตัดเหลือ LocalExecutor (จุดที่ต่างเขียนไว้หัวไฟล์) |
| `.devcontainer/` | ตั้งค่า Codespaces พร้อม Docker |
| `scripts/setup.sh` | สร้าง `.env` (`AIRFLOW_UID`, `FERNET_KEY` และ URL ของ Codespace) รันซ้ำได้ ค่าเดิมไม่หาย |
| `dags/ingest_yellow.py` | สคริปต์โหลด Yellow Cab ลง Postgres ไม่มี DAG แต่ Lab 1, 2 และ 7 import ไปใช้ |
| `dags/lab1_*.py` ถึง `dags/lab8_*.py` | DAG ของแต่ละ lab |

| Service | หน้าที่ |
| --- | --- |
| `airflow-apiserver` | UI และ API ที่ port 8080 |
| `airflow-scheduler` | สั่งงานตามตาราง และรัน task เอง เพราะใช้ LocalExecutor |
| `airflow-dag-processor` | อ่านไฟล์ใน `dags/` |
| `airflow-triggerer` | รอแทน task ที่เป็น deferrable |
| `postgres` | metadata ของ Airflow และตารางของ lab (database `airflow`) |

## ก่อน Lab 1: โหลดข้อมูล

```bash
docker compose exec airflow-scheduler python dags/ingest_yellow.py
docker compose exec postgres psql -U airflow -c "SELECT COUNT(*) FROM yellow_taxi_trips;"
```

ใช้เวลาหลายนาที ต้องได้ 1,369,765 แถว สคริปต์สร้างตารางใหม่ทุกครั้ง รันซ้ำแล้วแถวจึงไม่ซ้ำ

## Lab 1 ถึง 8

DAG ทุกตัวเริ่มแบบ paused ให้เปิดสวิตช์ก่อน Trigger และทำตามลำดับ เพราะ Lab 3, 6 และ 8 ใช้ตารางกับ Connection จาก lab ก่อนหน้า

| Lab | DAG | วิธีรัน | ผลที่ควรเห็น |
| --- | --- | --- | --- |
| 1 TaskFlow | `lab1_ingest_yellow` | Trigger | log ของ `report`: `loaded 1,369,765 rows` |
| 2 UI และ Admin | `lab2_ui_admin` | สร้าง pool กับ connection ตามด้านล่าง | ครั้งแรก `ingest` พัง สร้าง connection แล้ว Clear จึงผ่าน |
| 3 Schedule และ backfill | `lab3_daily_trips` | คำสั่ง backfill ด้านล่าง | `yellow_daily` ของ 2021-01-01 มี 24,827 เที่ยว |
| 4 Sensor | `lab4_sensor` | Trigger แล้ววางไฟล์ | `count_rows` ได้ 1369765 |
| 5 Template และ XCom | `lab5_template` | Logical date `2021-01-15` | log ของ `report`: `2021-01: 1,369,765 rows` |
| 6 Branch และ mapping | `lab6_branch` | Logical date `2021-01-02`, `2021-01-04`, `2021-03-01` | เสาร์ไป `weekend_path` จันทร์ไป `weekday_path` ส่วน มี.ค. ไม่มีข้อมูล `by_payment` จึงถูก skip |
| 7 Retry และ callback | `lab7_retry` | Trigger | `download` สำเร็จในครั้งที่ 3 |
| 8 Data quality | `lab8_quality` | Logical date `2021-01-02` | `check_columns` พัง และ `load_daily` ไม่รัน |

### Lab 2: Pool และ Connection

1. **Admin > Pools** สร้าง `lab_pool` ขนาด 1 **ก่อน** Trigger ถ้ายังไม่มี pool นี้ task จะค้าง ไม่ใช่พัง
2. Trigger แล้วดู log ของ `ingest` จะเห็น ``The conn_id `lab_pg` isn't defined``
3. **Admin > Connections** สร้าง `lab_pg` ชนิด Postgres: host `postgres`, port `5432`, login `airflow`, password `airflow`, database `airflow`
4. Clear task `ingest` พร้อม downstream

ถ้าต้องการสร้างด้วยคำสั่ง:

```bash
docker compose exec airflow-scheduler airflow pools set lab_pool 1 "Lab 2"
docker compose exec airflow-scheduler airflow connections add lab_pg \
  --conn-uri postgresql://airflow:airflow@postgres:5432/airflow
```

### Lab 3: Backfill

```bash
docker compose exec airflow-scheduler airflow backfill create \
  --dag-id lab3_daily_trips --from-date 2021-01-01 --to-date 2021-01-05
docker compose exec postgres psql -U airflow -c "SELECT * FROM yellow_daily ORDER BY trip_date;"
```

### Lab 4: วางไฟล์ให้ sensor

Trigger แล้วรอให้ `prep` เสร็จก่อน เพราะ `prep` ลบไฟล์เก่า จากนั้นรัน

```bash
docker compose exec airflow-scheduler curl -sSL \
  -o /tmp/taxi/landing/yellow_tripdata_2021-01.csv.gz \
  https://github.com/DataTalksClub/nyc-tlc-data/releases/download/yellow/yellow_tripdata_2021-01.csv.gz
```

### Lab 7: ทดลองให้พัง

- เปลี่ยน `execution_timeout` ของ `ingest` เป็น `timedelta(seconds=5)` เพื่อดู timeout
- เปลี่ยนเงื่อนไขใน `download` เป็น `ti.try_number < 10` เพื่อดู callback ข้อความ `ALERT: download failed after try 3` อยู่ใน log ของครั้งสุดท้าย (try 3)
- แก้กลับทั้งสองจุดแล้ว Trigger ให้ผ่านก่อนไป Lab 8 เพราะ `ingest` ที่ถูกตัดกลางทางทิ้งข้อมูลไว้ไม่ครบ

### Lab 8: แก้ให้ผ่าน

เปลี่ยน `TABLE` ใน `dags/lab8_quality.py` เป็น `"yellow_taxi_clean"` รอประมาณ 30 วินาที แล้ว **Clear run เดิม** ทั้ง run (Trigger ใหม่ด้วย Logical date เดิมไม่ได้ Airflow จะตอบ 409) ผลคือ `yellow_daily` ของ 2021-01-02 มี 32,105 เที่ยว

กฎเดียวกันใช้กับทุก lab ที่ระบุ Logical date: ถ้าจะรันวันเดิมซ้ำ ให้ Clear แทนการ Trigger

## คำสั่งที่ใช้บ่อย

```bash
docker compose logs -f airflow-scheduler                                # ดู log สด
docker compose exec airflow-scheduler airflow dags list-import-errors   # ไฟล์ DAG ไหนพัง
docker compose down                                                     # หยุด ข้อมูลยังอยู่
docker compose down -v                                                  # หยุดและลบข้อมูลใน Postgres ทั้งหมด
```

## แก้ปัญหา

| อาการ | วิธีแก้ |
| --- | --- |
| หน้าล็อกอินขึ้น `Invalid or unsafe next URL` ใน Codespaces | `bash scripts/setup.sh` แล้ว `docker compose up -d` |
| เขียน log ไม่ได้ (`Permission denied`) | เช็กว่า `AIRFLOW_UID` ใน `.env` ตรงกับ `id -u` แล้วรัน `docker compose up airflow-init` อีกครั้ง |
| ไฟล์ DAG ใหม่ไม่ขึ้นใน UI | รอประมาณ 30 วินาที แล้วเช็ก `airflow dags list-import-errors` |
| task ของ Lab 2 ค้างที่ scheduled | ยังไม่ได้สร้าง pool `lab_pool` |
| service restart วน | RAM ไม่พอ ใช้เครื่อง 8 GB ขึ้นไป |

บัญชีและรหัสผ่านใน repo นี้ใช้สำหรับเรียนเท่านั้น อย่านำไปใช้กับ production

ข้อมูล: [DataTalksClub/nyc-tlc-data](https://github.com/DataTalksClub/nyc-tlc-data)
