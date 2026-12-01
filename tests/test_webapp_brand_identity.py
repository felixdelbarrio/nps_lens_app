"""The generated WebApp identity must match the local design system and assets."""

import re
from base64 import b64decode
from pathlib import Path


def test_webapp_brand_identity_matches_local_assets():
    root = Path(__file__).resolve().parents[1]
    frontend = root / "frontend"
    webapp = root / "webapp/apps-script"
    identity = (webapp / "BrandIdentity.html").read_text(encoding="utf-8")
    local_css = (frontend / "src/styles.css").read_text(encoding="utf-8")
    design = (webapp / "DesignSystem.html").read_text(encoding="utf-8")
    fonts = frontend / "public/assets/fonts/bbva"
    expected = {
        ("BBVA Benton Sans", "400"): "BentonSansBBVA-Book.woff2",
        ("BBVA Benton Sans", "500"): "BentonSansBBVA-Medium.woff2",
        ("BBVA Benton Sans", "700"): "BentonSansBBVA-Bold.woff2",
        ("Tiempos Headline", "700"): "tiempos-headline-bold.woff2",
    }
    local_faces = re.findall(r"@font-face\s*\{([^}]+)\}", local_css)
    web_faces = re.findall(r"@font-face\s*\{([^}]+)\}", identity)
    for faces in (local_faces, web_faces):
        keys = [
            (
                re.search(r'font-family:\s*"([^"]+)"', face).group(1),
                re.search(r"font-weight:\s*(\d+)", face).group(1),
            )
            for face in faces
        ]
        assert len(keys) == len(expected)
        assert set(keys) == set(expected)
        for face, key in zip(faces, keys, strict=True):
            filename = expected[key]
            if faces is local_faces:
                assert f'/assets/fonts/bbva/{filename}"' in face
            else:
                encoded = re.search(r'data:font/woff2;base64,([^"\)]+)', face)
                assert encoded is not None
                assert b64decode(encoded.group(1), validate=True) == (fonts / filename).read_bytes()
            assert re.search(r"font-style:\s*normal", face)
            assert re.search(r"font-display:\s*swap", face)
            assert 'format("woff2")' in face
    for token, family in (("body", "BBVA Benton Sans"), ("heading", "Tiempos Headline")):
        assert f'--font-{token}: "{family}"' in design
    for key, path in (
        ("bbva-bei-logo", frontend / "public/assets/brand/bbva-bei.png"),
        ("bia-logo", frontend / "src/assets/brand/bia.svg"),
    ):
        encoded = re.search(rf'--asset-{key}:url\("data:[^;]+;base64,([^"\)]+)"\)', identity)
        assert encoded is not None
        assert b64decode(encoded.group(1), validate=True) == path.read_bytes()
    # BrandIdentity only embeds assets; layout belongs exclusively to DesignSystem.
    selectors = re.findall(r"([^{}]+)\{[^{}]*\}", identity)
    assert len(selectors) == 6
    assert all(re.search(r"(?:@font-face|:root)\s*$", selector) for selector in selectors)
