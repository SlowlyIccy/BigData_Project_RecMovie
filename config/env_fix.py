"""
Fix สำหรับ PySpark บน Windows:
1. Java 23: Security Manager ถูกลบออก
2. Hadoop: ต้องมี winutils.exe + hadoop.dll
3. NativeIO: ปิด Native IO เพื่อหลีกเลี่ยง DLL errors

import ไฟล์นี้ก่อน import pyspark เสมอ:
  from config.env_fix import apply_fixes
  apply_fixes()
"""
import os
import sys
import platform


def apply_fixes():
    """ตั้งค่า environment variables ที่จำเป็นสำหรับ PySpark บน Windows"""

    project_root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))

    # ──── Fix 1: HADOOP_HOME (Windows) ────
    if os.name == "nt":
        hadoop_dir = os.path.join(project_root, "hadoop")

        if os.path.exists(hadoop_dir):
            os.environ["HADOOP_HOME"] = hadoop_dir
            hadoop_bin = os.path.join(hadoop_dir, "bin")
            os.environ["PATH"] = hadoop_bin + ";" + os.environ.get("PATH", "")

            # ตั้ง HADOOP_CONF_DIR ให้อ่าน core-site.xml
            hadoop_conf = os.path.join(hadoop_dir, "etc", "hadoop")
            if os.path.exists(hadoop_conf):
                os.environ["HADOOP_CONF_DIR"] = hadoop_conf

    # ──── Fix 2: Java options ────
    java_opts = "-Djava.security.manager=allow"

    # เพิ่ม library path ให้ Java หา hadoop.dll ได้
    if os.name == "nt":
        hadoop_bin = os.path.join(project_root, "hadoop", "bin")
        if os.path.exists(hadoop_bin):
            java_opts += f" -Djava.library.path={hadoop_bin}"

    os.environ["JAVA_TOOL_OPTIONS"] = java_opts

    # ──── Fix 3: ป้องกัน Hadoop temp dir issues ────
    tmp_dir = os.path.join(project_root, "tmp", "hadoop")
    os.makedirs(tmp_dir, exist_ok=True)
    os.environ["HADOOP_TMP_DIR"] = tmp_dir


# Auto-apply เมื่อ import
apply_fixes()
