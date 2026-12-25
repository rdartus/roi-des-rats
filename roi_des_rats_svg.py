"""
Vectorisation haute fidélité en SVG 3 couleurs (#000000, #FFFFFF, #2066EC)
avec séparation exacte en 3 groupes : <g id="fond">, <g id="coffre">, <g id="rat">.
"""

import time
import numpy as np
import cv2
from PIL import Image
from skimage import measure
from skimage.graph import route_through_array
from scipy import ndimage


# Points de passage (y, x) le long du trait noir séparant le rat du coffre
SEAM_WAYPOINTS = [
    (342, 513),  # jonction haute col / coffre (dans le bleu)
    (360, 540),  # bord droit du col d'hermine
    (386, 554),  # angle du col
    (405, 570),  # épaule de la cape
    (425, 581),  # bord droit épaule
    (452, 578),  # arrière du bras
    (480, 589),  # touffes du coude
    (515, 597),  # pointe du coude
    (544, 582),  # dessous du coude
    (560, 578),  # bord droit cape derrière le dos
    (610, 575),  # pli vertical de la cape
    (660, 560),  # rentrant de la hanche
    (690, 563),  # haut de la cuisse
    (735, 574),  # courbe de la cuisse
    (780, 566),  # bas de la cuisse
    (815, 548),  # cheville
    (846, 526),  # sortie dans le bleu entre la patte et le pied du coffre
]


def fmt_num(v: float) -> str:
    s = f"{v:.1f}"
    if s.endswith(".0"):
        s = s[:-2]
    return "0" if s == "-0" else s


def field_to_svg_path(
    field: np.ndarray,
    level: float,
    width: int,
    tol: float = 0.28,
    min_area: float = 0.40,
) -> str:
    """Extrait les contours fermés (Marching Squares) et les encode en path SVG relatif."""
    padded = np.pad(field, 1, mode="constant", constant_values=level - 10.0)
    contours = measure.find_contours(padded, level=level)
    parts = []

    for c in contours:
        # Alignement sous-pixel exact : pad (+1) vers centre pixel (+0.5) => -0.5
        c = c - 0.5
        y, x = c[:, 0], c[:, 1]
        area = 0.5 * np.abs(np.dot(x, np.roll(y, -1)) - np.dot(y, np.roll(x, -1)))
        if area < min_area:
            continue

        if len(c) > 2 and np.allclose(c[0], c[-1], atol=1e-3):
            c = c[:-1]

        if tol > 0 and len(c) > 3:
            pts = np.stack([c[:, 1], c[:, 0]], axis=1).astype(np.float32).reshape(-1, 1, 2)
            approx = cv2.approxPolyDP(pts, epsilon=tol, closed=True).reshape(-1, 2)
        else:
            approx = np.stack([c[:, 1], c[:, 0]], axis=1)

        if len(approx) < 3:
            continue

        approx = np.clip(approx, 0.0, float(width))
        rx, ry = np.round(approx[:, 0], 1), np.round(approx[:, 1], 1)
        x0, y0 = rx[0], ry[0]
        dx, dy = np.round(np.diff(rx), 1), np.round(np.diff(ry), 1)

        rel_pairs = []
        for dxi, dyi in zip(dx, dy):
            if dxi == 0 and dyi == 0:
                continue
            sx, sy = fmt_num(dxi), fmt_num(dyi)
            rel_pairs.append(f"{sx}{sy}" if sy.startswith("-") else f"{sx} {sy}")

        if len(rel_pairs) >= 2:
            parts.append(f"M{fmt_num(x0)} {fmt_num(y0)}l" + " ".join(rel_pairs) + "Z")

    return "".join(parts)


def trace_rat_safe_seam(lum_fg: np.ndarray, alpha_fg: np.ndarray) -> np.ndarray:
    """Calcule la séparation exacte Rat / Coffre en suivant le centre du trait noir."""
    h, w = lum_fg.shape
    cost_img = (lum_fg / 255.0) ** 2 + 0.02
    cost_img[alpha_fg < 0.3] = 0.05

    seam_pts = []
    for (y0, x0), (y1, x1) in zip(SEAM_WAYPOINTS[:-1], SEAM_WAYPOINTS[1:]):
        pad = 14
        ymin, ymax = max(0, min(y0, y1) - pad), min(h, max(y0, y1) + pad + 1)
        xmin, xmax = max(0, min(x0, x1) - pad), min(w, max(x0, x1) + pad + 1)

        sub_cost = cost_img[ymin:ymax, xmin:xmax].copy()
        yy, xx = np.mgrid[ymin:ymax, xmin:xmax]
        vx, vy = float(x1 - x0), float(y1 - y0)
        dist_line = np.abs((xx - x0) * vy - (yy - y0) * vx) / max(np.hypot(vx, vy), 1.0)
        sub_cost += 0.015 * dist_line

        path, _ = route_through_array(
            sub_cost, (y0 - ymin, x0 - xmin), (y1 - ymin, x1 - xmin), fully_connected=True
        )
        for py, px in path[:-1]:
            seam_pts.append((px + xmin, py + ymin))
    seam_pts.append((SEAM_WAYPOINTS[-1][1], SEAM_WAYPOINTS[-1][0]))

    safe_poly = np.array(
        [(538, 336)] + seam_pts + [(526, 875), (960, 875), (960, 320), (560, 320)],
        dtype=np.int32,
    )
    safe_region = np.zeros((h, w), dtype=np.uint8)
    cv2.fillPoly(safe_region, [safe_poly], 1)
    return safe_region.astype(bool)


def vectorize_rat_and_safe(
    input_path: str,
    output_svg: str = "rat_coffre_simple.svg",
    blue_hex: str = "#2066EC",
    tol: float = 0.28,
    min_area: float = 0.40,
) -> str:
    """Génère le SVG 3 couleurs (#000000, #FFFFFF, bleu) avec Rat et Coffre séparés."""
    t0 = time.time()
    orig = np.array(Image.open(input_path).convert("RGB"))
    arr = orig.astype(np.float32)
    h, w = arr.shape[:2]

    # 1. Cadre noir extérieur et alpha continu des coins arrondis
    gray_raw = cv2.cvtColor(orig, cv2.COLOR_RGB2GRAY)
    outer_black = np.zeros((h, w), dtype=bool)
    for sy, sx in [(0, 0), (0, w - 1), (h - 1, 0), (h - 1, w - 1)]:
        mask = np.zeros((h + 2, w + 2), np.uint8)
        ff_img = (gray_raw < 40).astype(np.uint8) * 255
        cv2.floodFill(ff_img, mask, (sx, sy), 128)
        outer_black |= (ff_img == 128)

    corner_band = ndimage.binary_dilation(outer_black, iterations=4)
    icon_alpha = np.ones((h, w), dtype=np.float32)
    icon_alpha[outer_black] = 0.0
    icon_alpha[corner_band] = np.clip(arr[:, :, 2][corner_band] / 235.4, 0.0, 1.0)

    # 2. Détourage sous-pixel du sujet et décontamination du fond bleu
    b_bg = np.array([31.5, 101.8, 235.4], dtype=np.float32)
    alpha_fg = np.clip(1.0 - (arr[:, :, 2] - arr[:, :, 0] + 3.0) / 207.0, 0.0, 1.0)
    alpha_fg[icon_alpha < 0.5] = 0.0

    safe_a = np.maximum(alpha_fg, 0.25)[:, :, None]
    unmixed = np.clip((arr - (1.0 - alpha_fg[:, :, None]) * b_bg[None, None, :]) / safe_a, 0.0, 255.0)
    lum = 0.299 * unmixed[:, :, 0] + 0.587 * unmixed[:, :, 1] + 0.114 * unmixed[:, :, 2]

    confident_fg = (alpha_fg >= 0.50) & (icon_alpha >= 0.5)
    _, indices = ndimage.distance_transform_edt(~confident_fg, return_indices=True)
    lum_fg = lum[indices[0], indices[1]]

    # 3. Séparation Rat / Coffre (+2 px de recouvrement du coffre sous le rat)
    safe_region = trace_rat_safe_seam(lum_fg, alpha_fg)
    safe_underlap = ndimage.binary_dilation(safe_region, iterations=2)

    rat_alpha = np.where(~safe_region, alpha_fg, 0.0)
    safe_alpha = np.where(safe_underlap, alpha_fg, 0.0)

    # 4. Extraction des traits de gravure en noir pur (seuillage hybride multi-échelle)
    g_fine = cv2.GaussianBlur(lum_fg, (0, 0), sigmaX=2.2)
    g_mid = cv2.GaussianBlur(lum_fg, (0, 0), sigmaX=7.0)
    ink_field = (0.35 * 115.0 + 0.35 * (g_mid - 12.0) + 0.30 * (g_fine - 8.0)) - lum_fg

    ink_rat = np.where(ndimage.binary_dilation(rat_alpha >= 0.5, iterations=2), ink_field, -50.0)
    ink_safe = np.where(ndimage.binary_dilation(safe_alpha >= 0.5, iterations=2), ink_field, -50.0)

    # 5. Génération des 5 tracés SVG
    bg_d = field_to_svg_path(icon_alpha, 0.5, w, tol=0.20, min_area=100.0)
    safe_sil_d = field_to_svg_path(safe_alpha, 0.5, w, tol=0.25, min_area=1.0)
    rat_sil_d = field_to_svg_path(rat_alpha, 0.5, w, tol=0.25, min_area=1.0)
    safe_ink_d = field_to_svg_path(ink_safe, 0.0, w, tol=tol, min_area=min_area)
    rat_ink_d = field_to_svg_path(ink_rat, 0.0, w, tol=tol, min_area=min_area)

    svg_str = f"""<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {w} {h}" width="{w}" height="{h}">
  <defs>
    <clipPath id="clip-coffre"><path d="{safe_sil_d}" clip-rule="evenodd"/></clipPath>
    <clipPath id="clip-rat"><path d="{rat_sil_d}" clip-rule="evenodd"/></clipPath>
  </defs>
  <g id="fond">
    <rect width="{w}" height="{h}" fill="#000000"/>
    <path id="fond-bleu" d="{bg_d}" fill="{blue_hex}"/>
  </g>
  <g id="coffre">
    <path id="coffre-blanc" d="{safe_sil_d}" fill="#FFFFFF" fill-rule="evenodd"/>
    <path id="coffre-traits" d="{safe_ink_d}" fill="#000000" fill-rule="evenodd" clip-path="url(#clip-coffre)"/>
  </g>
  <g id="rat">
    <path id="rat-blanc" d="{rat_sil_d}" fill="#FFFFFF" fill-rule="evenodd"/>
    <path id="rat-traits" d="{rat_ink_d}" fill="#000000" fill-rule="evenodd" clip-path="url(#clip-rat)"/>
  </g>
</svg>"""

    with open(output_svg, "w", encoding="utf-8") as f:
        f.write(svg_str)

    print(f"SVG généré : {output_svg} ({len(svg_str) / 1024:.1f} Ko) en {time.time() - t0:.2f}s")
    return svg_str


if __name__ == "__main__":
    vectorize_rat_and_safe("image_d2f5af.jpg", "rat_coffre_simple.svg")