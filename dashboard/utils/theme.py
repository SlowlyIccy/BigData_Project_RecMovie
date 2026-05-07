"""
Dashboard Utilities — Theme Configuration
Streamlit theme settings
"""

# สร้างไฟล์ .streamlit/config.toml สำหรับ dark theme
STREAMLIT_CONFIG = """
[theme]
primaryColor = "#6c63ff"
backgroundColor = "#0f0c29"
secondaryBackgroundColor = "#1a1744"
textColor = "#ffffff"
font = "sans serif"

[server]
headless = true
port = 8501

[browser]
gatherUsageStats = false
"""


def create_streamlit_config():
    """สร้าง .streamlit/config.toml"""
    import os
    config_dir = os.path.join(os.path.dirname(__file__), "..", ".streamlit")
    os.makedirs(config_dir, exist_ok=True)

    config_path = os.path.join(config_dir, "config.toml")
    with open(config_path, "w") as f:
        f.write(STREAMLIT_CONFIG)

    return config_path


if __name__ == "__main__":
    path = create_streamlit_config()
    print(f"✅ Config created: {path}")
