"""
============================================================
🔧 SETUP HADOOP FOR WINDOWS
============================================================
ดาวน์โหลด winutils.exe ที่จำเป็นสำหรับ PySpark บน Windows
รันครั้งเดียว: python setup_hadoop.py
============================================================
"""
import os
import sys
import urllib.request
import ssl

PROJECT_ROOT = os.path.dirname(os.path.abspath(__file__))
HADOOP_DIR = os.path.join(PROJECT_ROOT, "hadoop")
HADOOP_BIN = os.path.join(HADOOP_DIR, "bin")

def setup():
    print("=" * 60)
    print("🔧 SETUP HADOOP FOR WINDOWS (PySpark)")
    print("=" * 60)

    # สร้างโฟลเดอร์
    os.makedirs(HADOOP_BIN, exist_ok=True)
    print(f"   📂 Created: {HADOOP_BIN}")

    winutils_path = os.path.join(HADOOP_BIN, "winutils.exe")

    if os.path.exists(winutils_path):
        print(f"   ✅ winutils.exe already exists!")
    else:
        # ดาวน์โหลด winutils.exe จาก GitHub
        url = "https://raw.githubusercontent.com/cdarlint/winutils/master/hadoop-3.3.6/bin/winutils.exe"
        print(f"   📥 Downloading winutils.exe ...")
        print(f"      URL: {url}")

        try:
            # สร้าง SSL context ที่ยอมรับ certificate
            ctx = ssl.create_default_context()
            ctx.check_hostname = False
            ctx.verify_mode = ssl.CERT_NONE

            urllib.request.urlretrieve(url, winutils_path)
            print(f"   ✅ Downloaded to: {winutils_path}")
        except Exception as e:
            print(f"   ❌ Download failed: {e}")
            print()
            print("   📌 วิธีแก้ด้วยตัวเอง:")
            print("   1. ไปที่ https://github.com/cdarlint/winutils")
            print("   2. ดาวน์โหลด hadoop-3.3.6/bin/winutils.exe")
            print(f"   3. วางไฟล์ที่: {winutils_path}")
            return False

    # ดาวน์โหลด hadoop.dll ด้วย (จำเป็นสำหรับบาง operation)
    hadoop_dll_path = os.path.join(HADOOP_BIN, "hadoop.dll")
    if not os.path.exists(hadoop_dll_path):
        url_dll = "https://raw.githubusercontent.com/cdarlint/winutils/master/hadoop-3.3.6/bin/hadoop.dll"
        print(f"   📥 Downloading hadoop.dll ...")
        try:
            ctx = ssl.create_default_context()
            ctx.check_hostname = False
            ctx.verify_mode = ssl.CERT_NONE
            urllib.request.urlretrieve(url_dll, hadoop_dll_path)
            print(f"   ✅ Downloaded to: {hadoop_dll_path}")
        except Exception as e:
            print(f"   ⚠️ hadoop.dll download failed (optional): {e}")

    # Set environment variables
    os.environ["HADOOP_HOME"] = HADOOP_DIR
    os.environ["PATH"] = HADOOP_BIN + ";" + os.environ.get("PATH", "")

    print()
    print("=" * 60)
    print("🎉 SETUP COMPLETE!")
    print("=" * 60)
    print(f"   HADOOP_HOME = {HADOOP_DIR}")
    print()
    print("   ⚠️ หมายเหตุ: ตั้ง Environment Variable ถาวร:")
    print(f'   setx HADOOP_HOME "{HADOOP_DIR}"')
    print()

    # ตั้ง HADOOP_HOME ถาวรด้วย setx
    try:
        os.system(f'setx HADOOP_HOME "{HADOOP_DIR}"')
        print("   ✅ HADOOP_HOME ถูกตั้งค่าถาวรแล้ว!")
    except:
        print("   ⚠️ ไม่สามารถตั้ง HADOOP_HOME ถาวรได้ ต้องตั้งเอง")

    print()
    print("   🚀 ตอนนี้รัน pipeline/benchmark ได้แล้ว:")
    print("      python src/benchmark.py")
    print("      python src/pipeline.py")
    return True


if __name__ == "__main__":
    setup()
