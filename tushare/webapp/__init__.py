# -*- coding:utf-8 -*-
"""
TuShare Streamlit Web Application
"""


def launch():
    """Launch the Streamlit web app."""
    import subprocess
    import sys
    import os

    app_path = os.path.join(os.path.dirname(__file__), 'app.py')
    subprocess.run([sys.executable, "-m", "streamlit", "run", app_path])
