"""
Data Quality Checks
ตรวจสอบคุณภาพข้อมูลในแต่ละขั้นตอนของ pipeline
"""
from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from src.utils.logger import get_logger

log = get_logger("quality_checks")


def check_row_count(df: DataFrame, name: str, min_rows: int = 1) -> bool:
    """ตรวจจำนวน rows ต้องมากกว่า min_rows"""
    count = df.count()
    if count < min_rows:
        log.error(f"❌ {name}: row count = {count:,} (ต้องการ ≥ {min_rows:,})")
        return False
    log.info(f"✅ {name}: row count = {count:,}")
    return True


def check_null_percentage(df: DataFrame, name: str, columns: list, max_null_pct: float = 5.0) -> bool:
    """ตรวจ % null ของแต่ละ column ต้องไม่เกิน max_null_pct"""
    total = df.count()
    all_passed = True

    for col in columns:
        null_count = df.filter(F.col(col).isNull()).count()
        null_pct = (null_count / total * 100) if total > 0 else 0

        if null_pct > max_null_pct:
            log.error(f"❌ {name}.{col}: null = {null_pct:.2f}% (max: {max_null_pct}%)")
            all_passed = False
        else:
            log.info(f"✅ {name}.{col}: null = {null_pct:.2f}%")

    return all_passed


def check_duplicates(df: DataFrame, name: str, key_columns: list) -> bool:
    """ตรวจว่าไม่มี duplicate rows ตาม key columns"""
    total = df.count()
    distinct = df.select(key_columns).distinct().count()
    dup_count = total - distinct

    if dup_count > 0:
        log.warning(f"⚠️ {name}: พบ {dup_count:,} duplicates (จาก {total:,} rows)")
        return False
    log.info(f"✅ {name}: ไม่พบ duplicates ({total:,} rows)")
    return True


def check_value_range(df: DataFrame, name: str, column: str, min_val: float, max_val: float) -> bool:
    """ตรวจว่าค่าอยู่ในช่วงที่กำหนด"""
    stats = df.select(
        F.min(column).alias("min_val"),
        F.max(column).alias("max_val")
    ).collect()[0]

    actual_min = stats["min_val"]
    actual_max = stats["max_val"]

    if actual_min < min_val or actual_max > max_val:
        log.error(f"❌ {name}.{column}: range [{actual_min}, {actual_max}] (ต้องการ [{min_val}, {max_val}])")
        return False
    log.info(f"✅ {name}.{column}: range [{actual_min}, {actual_max}]")
    return True


def check_schema(df: DataFrame, name: str, expected_columns: list) -> bool:
    """ตรวจว่ามี column ครบตามที่กำหนด"""
    actual_columns = set(df.columns)
    expected_set = set(expected_columns)
    missing = expected_set - actual_columns

    if missing:
        log.error(f"❌ {name}: ขาด columns: {missing}")
        return False
    log.info(f"✅ {name}: schema ครบ ({len(actual_columns)} columns)")
    return True


def run_bronze_checks(df: DataFrame, name: str) -> bool:
    """ชุดตรวจสอบสำหรับ Bronze layer"""
    log.info(f"🔍 Running Bronze checks for: {name}")
    return check_row_count(df, name)


def run_silver_checks(df: DataFrame, name: str, key_columns: list, required_columns: list) -> bool:
    """ชุดตรวจสอบสำหรับ Silver layer"""
    log.info(f"🔍 Running Silver checks for: {name}")
    results = [
        check_row_count(df, name),
        check_schema(df, name, required_columns),
        check_null_percentage(df, name, required_columns),
        check_duplicates(df, name, key_columns),
    ]
    return all(results)


def run_gold_checks(df: DataFrame, name: str, required_columns: list) -> bool:
    """ชุดตรวจสอบสำหรับ Gold layer"""
    log.info(f"🔍 Running Gold checks for: {name}")
    results = [
        check_row_count(df, name),
        check_schema(df, name, required_columns),
    ]
    return all(results)
