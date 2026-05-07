"""
Re-download hadoop.dll and winutils.exe for PySpark on Windows
ใช้หลาย source เพื่อให้แน่ใจว่าได้ไฟล์ที่ถูกต้อง
"""
import os
import urllib.request
import ssl
import hashlib

PROJECT_ROOT = os.path.dirname(os.path.abspath(__file__))
HADOOP_BIN = os.path.join(PROJECT_ROOT, "hadoop", "bin")

# หลาย URL sources สำหรับ winutils
SOURCES = [
    {
        "name": "cdarlint/winutils (hadoop-3.3.6)",
        "winutils": "https://raw.githubusercontent.com/cdarlint/winutils/master/hadoop-3.3.6/bin/winutils.exe",
        "hadoop_dll": "https://raw.githubusercontent.com/cdarlint/winutils/master/hadoop-3.3.6/bin/hadoop.dll",
    },
    {
        "name": "cdarlint/winutils (hadoop-3.3.5)",
        "winutils": "https://raw.githubusercontent.com/cdarlint/winutils/master/hadoop-3.3.5/bin/winutils.exe",
        "hadoop_dll": "https://raw.githubusercontent.com/cdarlint/winutils/master/hadoop-3.3.5/bin/hadoop.dll",
    },
    {
        "name": "kontext-tech/winutils (hadoop-3.3.1)",
        "winutils": "https://raw.githubusercontent.com/kontext-tech/winutils/master/hadoop-3.3.1/bin/winutils.exe",
        "hadoop_dll": "https://raw.githubusercontent.com/kontext-tech/winutils/master/hadoop-3.3.1/bin/hadoop.dll",
    },
]


def download_file(url, dest):
    """Download file with SSL bypass"""
    ctx = ssl.create_default_context()
    ctx.check_hostname = False
    ctx.verify_mode = ssl.CERT_NONE

    req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0"})
    with urllib.request.urlopen(req, context=ctx) as response:
        data = response.read()

    with open(dest, "wb") as f:
        f.write(data)

    return len(data)


def main():
    os.makedirs(HADOOP_BIN, exist_ok=True)

    print("=" * 60)
    print("🔧 RE-DOWNLOADING HADOOP BINARIES")
    print("=" * 60)

    # ลบไฟล์เก่า
    for fname in ["winutils.exe", "hadoop.dll"]:
        fpath = os.path.join(HADOOP_BIN, fname)
        if os.path.exists(fpath):
            old_size = os.path.getsize(fpath)
            print(f"   🗑️ Removing old {fname} ({old_size:,} bytes)")
            os.remove(fpath)

    # ลองโหลดจากหลาย source
    for source in SOURCES:
        print(f"\n📥 Trying: {source['name']}")

        try:
            # Download winutils.exe
            wu_path = os.path.join(HADOOP_BIN, "winutils.exe")
            wu_size = download_file(source["winutils"], wu_path)
            print(f"   ✅ winutils.exe: {wu_size:,} bytes")

            # Download hadoop.dll
            dll_path = os.path.join(HADOOP_BIN, "hadoop.dll")
            dll_size = download_file(source["hadoop_dll"], dll_path)
            print(f"   ✅ hadoop.dll: {dll_size:,} bytes")

            # เช็คว่าไฟล์ไม่เล็กเกินไป (ถ้าเล็กกว่า 10KB = อาจเป็น error page)
            if wu_size > 10000 and dll_size > 10000:
                print(f"\n🎉 Downloaded successfully from {source['name']}!")
                return True
            else:
                print(f"   ⚠️ Files too small, trying next source...")
                continue

        except Exception as e:
            print(f"   ❌ Failed: {e}")
            continue

    print("\n❌ All sources failed!")
    print("📌 โหลดเองจาก: https://github.com/cdarlint/winutils")
    return False


if __name__ == "__main__":
    main()
