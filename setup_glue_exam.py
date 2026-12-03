import argparse
import boto3

FILES = {
    "2026-11-01/orders_a.csv": """order_id,customer_id,order_date,amount,status
1001,C01,2026-11-01,250.00,delivered
1002,C02,2026-11-01,120.50,Delivered
1003,,2026-11-01,80.00,pending
1004,C03,2026-11-01,-15.00,cancelled
""",
    "2026-11-01/orders_b.csv": """order_id,customer_id,order_date,amount,status
1005,C01,2026-11-01,400.00,DELIVERED
1006,C04,2026-11-01,abc,pending
1002,C02,2026-11-01,120.50,delivered
""",
    "2026-11-02/orders_a.csv": """order_id,customer_id,order_date,amount,status
1007,C02,2026-11-02,90.00,delivered
1008,C05,2026-11-02,310.25, pending
1009,C01,2026-11-02,0,delivered
""",
    "2026-11-03/orders_a.csv": """order_id,customer_id,order_date,amount,status
1010,C03,2026-11-03,75.00,delivered
1011,C04,2026-11-03,150.00,CANCELLED
""",
    "2026-11-03/orders_b.csv": """order_id,customer_id,order_date,amount,status
1012,C05,2026-11-03,220.00,delivered
,C01,2026-11-03,60.00,pending
""",
}

parser = argparse.ArgumentParser(description="Upload the Glue exam sample files to S3")
parser.add_argument("--bucket", required=True, help="exam bucket name, without s3://")
parser.add_argument("--name", required=True, help="your first name in lower case, e.g. harshit")
args = parser.parse_args()

s3 = boto3.client("s3")
for path, text in FILES.items():
    day, file_name = path.split("/")
    key = f"{args.name}/raw/orders/dt={day}/{file_name}"
    s3.put_object(Bucket=args.bucket, Key=key, Body=text.encode("utf-8"))
    print(f"uploaded s3://{args.bucket}/{key}")
