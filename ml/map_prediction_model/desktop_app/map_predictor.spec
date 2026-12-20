# -*- mode: python ; coding: utf-8 -*-

from pathlib import Path
import os


package_root = Path(SPECPATH).resolve().parent
entrypoint = package_root / "desktop_app" / "package_entry.py"
build_info_file = os.environ.get("CS_MAP_PREDICTOR_BUILD_INFO_FILE")
datas = []
if build_info_file:
    build_info_path = Path(build_info_file).resolve()
    if build_info_path.is_file():
        datas.append((str(build_info_path), "."))


a = Analysis(
    [str(entrypoint)],
    pathex=[str(package_root)],
    binaries=[],
    datas=datas,
    hiddenimports=[
        "desktop_app.config",
        "desktop_app.main",
        "desktop_app.presenter",
        "predict_match_maps",
        "v2_inference_client",
    ],
    hookspath=[],
    hooksconfig={},
    runtime_hooks=[],
    excludes=[
        "map_prediction_model.artifacts",
        "artifacts",
        "tests",
        "pytest",
    ],
    noarchive=False,
    optimize=0,
)
pyz = PYZ(a.pure)

exe = EXE(
    pyz,
    a.scripts,
    [],
    exclude_binaries=True,
    name="CSMapPredictor",
    debug=False,
    bootloader_ignore_signals=False,
    strip=False,
    upx=True,
    console=False,
    disable_windowed_traceback=False,
    argv_emulation=False,
    target_arch=None,
    codesign_identity=None,
    entitlements_file=None,
)
coll = COLLECT(
    exe,
    a.binaries,
    a.datas,
    strip=False,
    upx=True,
    upx_exclude=[],
    name="CSMapPredictor",
)
