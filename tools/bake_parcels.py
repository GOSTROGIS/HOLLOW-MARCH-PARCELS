#!/usr/bin/env python3
"""Bake parcel polygons + address points per Hollow March region.

Shape matches HOLLOW-MARCH-UTILITIES / HOLLOW-MARCH-LAYERS data/<slug>.json:
{slug,bbox,origin{lat,lon},counts,lines[{t,k,p}],points[{t,k,p}],sources}
Coords: local metres from region origin, x east, y north,
kx=111320*cos(lat0), ky=110540. Parcel polygons publish as simplified
closed rings in `lines` (t=parcels,k=parcel); address points in `points`
(t=addresses,k=address); parcel centroids that replace polygons under
budget pressure publish as points (t=parcels,k=parcel-centroid).

Budget <=500 KB/region: dense sources are stride-sampled by feature id
before fetch, rings are Douglas-Peucker simplified with escalating
tolerance, then grid-thinned (one feature per cell, largest ring kept,
cell size escalates) so spatial spread is kept. Provenance and licence
as recorded in the funnel catalogue / layer document go in index.json
and each data file's `sources`.
"""
import json, math, sys, time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
import requests

ROOT = Path(__file__).resolve().parent.parent
CACHE = Path.home() / "workspace/hm-parcels-work/cache"
CACHE.mkdir(parents=True, exist_ok=True)
UA = {"User-Agent": "HOLLOW-MARCH-PARCELS bake (github.com/GOSTROGIS/HOLLOW-MARCH-PARCELS)"}
BUDGET = 500_000
TARGET = 485_000
FETCH_CAP = 6500

# source: (id, title, kind, endpoint, licence, distributionRestricted)
# kind: parcel | address ; endpoint: ArcGIS layer URL, or "BCWFS" for ParcelMap BC
WA = ("us-wa-watech-current-parcels-2026", "Washington Statewide Parcels 2026 — WaTech Current_Parcels",
      "parcel", "https://services.arcgis.com/jsIt88o09Q0r1j8h/arcgis/rest/services/Current_Parcels/FeatureServer/0",
      "Washington Technology Solutions (WaTech), Washington State Counties (copyright as stated in the layer document)", None)
BC = ("bc-databc-pmbc-parcel-fabric-poly-svw", "BC — ParcelMap BC Parcel Fabric",
      "parcel", "BCWFS", "Open Government Licence - British Columbia", None)
NV = ("us-nv-dcnr-county-parcels", "Nevada County Parcels (state-compiled)",
      "parcel", "https://arcgis.water.nv.gov/arcgis/rest/services/BaseLayers/County_Parcels_in_Nevada/MapServer/0",
      "n/a (as recorded in the funnel catalogue)", None)
UT = ("us-ut-ugrc-statewide-parcels", "Utah Statewide Parcels (UGRC SGID)",
      "parcel", "https://services1.arcgis.com/99lidPhWCzftIe9K/ArcGIS/rest/services/UtahStatewideParcels/FeatureServer/0",
      "n/a (as recorded in the funnel catalogue)", None)
UT_ADDR = ("us-ut-ugrc-address-points", "Utah Address Points (UGRC SGID)",
           "address", "https://services1.arcgis.com/99lidPhWCzftIe9K/ArcGIS/rest/services/UtahAddressPoints/FeatureServer/0",
           "n/a (as recorded in the funnel catalogue)", None)
YT = ("conv-ca-yt-geoyukon-geoyukon-gy-landtenure-land-parcels-polygon-surveyed",
      "GeoYukon/GY_LandTenure / Land Parcels Polygon - Surveyed — Government of Yukon (GeoYukon)",
      "parcel", "https://mapservices.gov.yk.ca/arcgis/rest/services/GeoYukon/GY_LandTenure/MapServer/27",
      "Open Government Licence - Yukon", None)
YT_ADDR = ("conv-ca-yt-geoyukon-geoyukon-gy-peoplestructures-civic-address-point",
           "GeoYukon/GY_PeopleStructures / Civic Address Point — Government of Yukon (GeoYukon)",
           "address", "https://mapservices.gov.yk.ca/arcgis/rest/services/GeoYukon/GY_PeopleStructures/MapServer/3",
           "Open Government Licence - Yukon", None)
KENAI = ("us-ak-kenai-peninsula-parcels", "Kenai Peninsula Borough Parcels (Redacted Parcels view)",
         "parcel", "https://services.arcgis.com/ba4DH9pIcqkXJVfl/arcgis/rest/services/Redacted_Parcels_view/FeatureServer/0",
         "n/a (as recorded in the funnel catalogue)", None)
JUNEAU_DNR = ("ak-dnr-borough-parcels-juneau", "City & Borough of Juneau Parcels — Alaska DNR Administrative Borough Parcels archive (layer 3)",
              "parcel", "https://arcgis.dnr.alaska.gov/arcgis/rest/services/OpenData/Administrative_BoroughParcels/FeatureServer/3",
              "Alaska Department of Natural Resources (copyright as stated in the layer document)", None)
MARION = ("us-or-marion-county-parcels", "Marion County, Oregon — Public Parcels",
          "parcel", "https://gis.co.marion.or.us/arcgis/rest/services/Public/Parcels/MapServer/0",
          "Marion County (no licence stated in the layer document)", None)
METRO = ("us-or-metro-rlis-taxlots-public", "Taxlots (Public) — Oregon Metro RLIS",
         "parcel", "https://services2.arcgis.com/McQ0OlIABe29rJJy/arcgis/rest/services/Taxlots_(Public)/FeatureServer/3",
         "Oregon Metro (copyright as stated in the layer document)", None)
METRO_ADDR = ("us-or-metro-master-address-file", "Master Address File MAF — Oregon Metro RLIS",
              "address", "https://services2.arcgis.com/McQ0OlIABe29rJJy/arcgis/rest/services/Master_Address_File_MAF/FeatureServer/0",
              "Oregon Metro (copyright as stated in the layer document)", None)
CLATSOP = ("us-or-clatsop-county-taxlots", "Clatsop County, Oregon — Taxlot accounts",
           "parcel", "https://services8.arcgis.com/l89P2qlKPxgrFDLw/arcgis/rest/services/Taxlot_accounts_12142026/FeatureServer/0",
           "Clatsop County (no licence stated in the layer document)", None)
MONO = ("us-ca-mono-county-tax-parcels", "Mono County, California — TaxParcels (OpenData Cadastral)",
        "parcel", "https://gis.mono.ca.gov/webgis/rest/services/OpenData/Cadastral/MapServer/1",
        "Mono County GIS (no licence stated in the layer document)", None)
TFCO = ("us-id-twin-falls-county-parcels", "Twin Falls County, Idaho — TFCO Parcels",
        "parcel", "https://services1.arcgis.com/CNPdEkvnGl65jCX8/arcgis/rest/services/TFCO_Parcels/FeatureServer/0",
        "Twin Falls County / Idaho Geospatial Office (no licence stated in the layer document)", None)
WASHOE_ADDR = ("us-nv-washoe-county-addresses", "Washoe County Addresses",
               "address", "https://wcgisweb.washoecounty.us/arcgis/rest/services/OpenData/OpenData/FeatureServer/8",
               "n/a (as recorded in the funnel catalogue)", None)

REGION_SOURCES = {
    "anchor-field": [WA],
    "blind-serai": [NV, WASHOE_ADDR],
    "cairnmarket": [YT, YT_ADDR],
    "cinderward": [BC],
    "court-common": [BC],
    "dunmire-ferry": [WA],
    "ebb-strand": [KENAI],
    "far-mile": [BC],
    "gloamharbor": [CLATSOP, WA],
    "hollow-abbey": [MARION, METRO, METRO_ADDR],
    "howe-sound": [BC],
    "innermost-village": [WA],
    "last-bed": [BC],
    "mirror-salt": [UT, NV, UT_ADDR],
    "ninth-mile": [BC],
    "pale-measure": [UT, UT_ADDR],
    "rime-lantern": [JUNEAU_DNR],
    "rushlight-fen": [BC, WA],
    "salt-watch": [TFCO, NV],
    "sluice-chapel": [WA],
    "smothered-kiln": [BC],
    "unclaimed-fields": [MONO],
    "washhouse-row": [BC],
    "white-meridian": [NV, MONO],
    "white-wells": [NV],
}

# Catalogue sources in the region jurisdictions that were checked and
# could not be fetched / do not intersect. Recorded plainly in index.json.
UNFETCHABLE = [
    {"id": "us-wa-spokane-parcel", "note": "Spokane County only; no region bbox intersects"},
    {"id": "us-wa-pierce-parcels-regional / us-wa-snohomish-parcels-regional / us-wa-seattle-city-property-parcels / us-wa-dnr-ocio-county-tax-parcels / us-wa-wdfw-locators-parcel-owner",
     "note": "county/city subsets or mirrors of the WaTech statewide layer used instead"},
    {"id": "us-wa-dnr-managed-land-parcels", "note": "DNR managed-land subset only; statewide tax parcels used instead"},
    {"id": "us-or-metro-rlis-taxlots-public (gloamharbor)", "note": "0 features in the gloamharbor bbox (Clatsop County is outside Metro RLIS); Clatsop County taxlots used"},
    {"id": "us-ca-los-angeles-parcels / us-ca-orange-county-parcels / us-ca-alameda-county-parcel-boundaries / us-ca-san-francisco-parcels",
     "note": "none intersect the California region bboxes (Mono/Inyo/Esmeralda/Nye); Mono County TaxParcels and Nevada county parcels used"},
    {"id": "us-ca-inyo-county-parcelspublic", "note": "Inyo County ParcelsPublic queried for white-meridian: 0 features in bbox"},
    {"id": "us-nv-las-vegas-parcels / us-nv-reno-parcels", "note": "city subsets outside the Nevada region bboxes; state-compiled county parcels used"},
    {"id": "us-nv-washoe-county-parcels", "note": "Washoe subset of the state-compiled layer used for blind-serai; Washoe address points fetched separately"},
    {"id": "us-ut-* county/city parcel and address layers", "note": "county/city subsets of the UGRC statewide parcel and address layers used instead"},
    {"id": "us-id-igo-statewide-parcels / us-id-igo-statewide-parcel-centroids / us-id-igo-site-structure-address-points",
     "note": "0 features in the salt-watch bbox (Twin Falls County does not contribute to the state layer); Twin Falls County TFCO parcels used"},
    {"id": "us-id-benewah/boundary/camas/shoshone/ada-parcels", "note": "counties outside the salt-watch bbox"},
    {"id": "us-ak-juneau-parcels", "note": "City and Borough of Juneau service (epv.ci.juneau.ak.us) returned 503 maintenance page; Alaska DNR borough-parcel archive layer for Juneau used instead"},
    {"id": "us-ak-dnr-land-sale-subdivisions / us-ak-dcra-ancsa-mlt-parcels / us-ak-fairbanks-north-star / denali / north-slope / sitka / skagway / matanuska-susitna parcels",
     "note": "boroughs/subsets outside the Alaska region bboxes"},
    {"id": "conv-us-nv-dcnr-county-parcels / conv-us-ut-ugrc-statewide-parcels", "note": "catalogue conversion entries with no endpoint; the live services above used"},
    {"id": "overture-addresses", "note": "North America address points as a single PMTiles archive; not extracted per-region in this bake, address points come from the jurisdictional services above"},
]


def get(url, params, timeout=120, method="POST"):
    last = None
    for attempt in range(4):
        try:
            r = (requests.post(url, data=params, headers=UA, timeout=timeout) if method=="POST"
                 else requests.get(url, params=params, headers=UA, timeout=timeout))
            if r.status_code == 200:
                return r
            last = f"HTTP {r.status_code}"
        except Exception as e:
            last = str(e)
        time.sleep(3 * (attempt + 1))
    raise RuntimeError(f"{url}: {last}")


def arc_oid(url):
    j = get(url, {"f": "json"}).json()
    if j.get("objectIdField"):
        return j["objectIdField"]
    for f in j.get("fields", []):
        if f.get("type") == "esriFieldTypeOID":
            return f["name"]
    return "OBJECTID"


def arc_features(url, bbox):
    """GeoJSON geometries (lon/lat) intersecting bbox; stride-sampled by id when dense."""
    S, W, N, E = bbox
    geom = {"geometry": f"{W},{S},{E},{N}", "geometryType": "esriGeometryEnvelope",
            "inSR": 4326, "spatialRel": "esriSpatialRelIntersects"}
    cnt = get(url + "/query", dict(where="1=1", returnCountOnly="true", f="json", **geom)).json()
    if "error" in cnt:
        raise RuntimeError(f"count error {cnt['error']}")
    total = cnt["count"]
    if total == 0:
        return total, []
    oid = arc_oid(url)
    base = dict(outFields=oid, outSR=4326, geometryPrecision=6,
                maxAllowableOffset=0.00003, f="geojson")
    feats = []
    if total > FETCH_CAP:
        stride = -(-total // FETCH_CAP)
        try:
            mc = get(url + "/query", dict(where=f"MOD({oid},{stride})=0",
                                          returnCountOnly="true", f="json", **geom)).json()
            if "count" in mc and mc["count"] > 0:
                offset = 0
                while offset < mc["count"]:
                    j = get(url + "/query", dict(where=f"MOD({oid},{stride})=0",
                                                 orderByFields=oid, resultOffset=offset,
                                                 resultRecordCount=1000, **geom, **base)).json()
                    page = [f["geometry"] for f in j.get("features", []) if f.get("geometry")]
                    if not page:
                        break
                    feats += page
                    offset += 1000
                return total, feats
        except Exception:
            feats = []
        ids = get(url + "/query", dict(where="1=1", returnIdsOnly="true", f="json", **geom),
                  timeout=180).json().get("objectIds") or []
        ids = sorted(ids)
        step = len(ids) / FETCH_CAP
        sampled = [ids[int(i * step)] for i in range(FETCH_CAP)]
        for i in range(0, len(sampled), 350):
            batch = sampled[i:i + 350]
            j = get(url + "/query", dict(objectIds=",".join(map(str, batch)), **base)).json()
            feats += [f["geometry"] for f in j.get("features", []) if f.get("geometry")]
    else:
        offset = 0
        while offset < total:
            j = get(url + "/query", dict(where="1=1", orderByFields=oid,
                                         resultOffset=offset, resultRecordCount=1000,
                                         **geom, **base)).json()
            page = [f["geometry"] for f in j.get("features", []) if f.get("geometry")]
            if not page:
                break
            feats += page
            offset += 1000
    return total, feats


def bc_features(bbox):
    S, W, N, E = bbox
    base_url = "https://openmaps.gov.bc.ca/geo/pub/WHSE_CADASTRE.PMBC_PARCEL_FABRIC_POLY_SVW/ows"
    common = dict(service="WFS", version="2.0.0", request="GetFeature",
                  typeNames="WHSE_CADASTRE.PMBC_PARCEL_FABRIC_POLY_SVW")
    bb = f"{S},{W},{N},{E},urn:ogc:def:crs:EPSG::4326"
    r = get(base_url, dict(resultType="hits", bbox=bb, **common), method="GET")
    import re
    m = re.search(r'numberMatched="(\d+)"', r.text)
    total = int(m.group(1)) if m else 0
    if total == 0:
        return total, []
    feats = []
    if total > FETCH_CAP:
        ids = []
        start = 0
        while start < total:
            j = get(base_url, dict(outputFormat="application/json",
                                   propertyName="PARCEL_FABRIC_POLY_ID",
                                   count=10000, startIndex=start, bbox=bb, sortBy="PARCEL_FABRIC_POLY_ID", **common),
                    timeout=180, method="GET").json()
            page = [f["properties"]["PARCEL_FABRIC_POLY_ID"] for f in j.get("features", [])]
            if not page:
                break
            ids += page
            start += len(page)
        ids = sorted(set(ids))
        step = len(ids) / FETCH_CAP
        sampled = [ids[int(i * step)] for i in range(FETCH_CAP)]
        for i in range(0, len(sampled), 100):
            batch = sampled[i:i + 100]
            j = get(base_url, dict(outputFormat="application/json", srsName="EPSG:4326",
                                   cql_filter=f"PARCEL_FABRIC_POLY_ID IN ({','.join(map(str, batch))})",
                                   **common), method="GET").json()
            feats += [f["geometry"] for f in j.get("features", []) if f.get("geometry")]
    else:
        start = 0
        while start < total:
            j = get(base_url, dict(outputFormat="application/json", srsName="EPSG:4326",
                                   count=2000, startIndex=start, bbox=bb,
                                   sortBy="PARCEL_FABRIC_POLY_ID", **common), method="GET").json()
            page = [f["geometry"] for f in j.get("features", []) if f.get("geometry")]
            if not page:
                break
            feats += page
            start += 2000
    return total, feats


def fetch(slug, src, bbox):
    sid, title, kind, endpoint, licence, restricted = src
    cache = CACHE / f"{slug}--{sid}.json"
    if cache.exists():
        d = json.loads(cache.read_text())
        return d["total"], d["geometries"]
    if endpoint == "BCWFS":
        total, geoms = bc_features(bbox)
    else:
        total, geoms = arc_features(endpoint, bbox)
    cache.write_text(json.dumps({"total": total, "geometries": geoms}))
    print(slug, sid, "total", total, "fetched", len(geoms), flush=True)
    return total, geoms


def dp(pts, tol):
    if len(pts) < 3:
        return pts
    if pts[0] == pts[-1] and len(pts) > 3:
        ax, ay = pts[0]
        far = max(range(1, len(pts) - 1),
                  key=lambda i: (pts[i][0] - ax) ** 2 + (pts[i][1] - ay) ** 2)
        return dp(pts[:far + 1], tol)[:-1] + dp(pts[far:], tol)
    keep = [False] * len(pts)
    keep[0] = keep[-1] = True
    stack = [(0, len(pts) - 1)]
    while stack:
        a, b = stack.pop()
        ax, ay = pts[a]
        bx, by = pts[b]
        dx, dy = bx - ax, by - ay
        L = math.hypot(dx, dy) or 1e-9
        worst, wi = tol, -1
        for i in range(a + 1, b):
            d = abs((pts[i][0] - ax) * dy - (pts[i][1] - ay) * dx) / L
            if d > worst:
                worst, wi = d, i
        if wi > 0:
            keep[wi] = True
            stack += [(a, wi), (wi, b)]
    return [p for p, k in zip(pts, keep) if k]


def rings_of(geom):
    t, c = geom.get("type"), geom.get("coordinates") or []
    if t == "Polygon" and c:
        return [c[0]]
    if t == "MultiPolygon":
        rings = [poly[0] for poly in c if poly]
        rings.sort(key=lambda r: -len(r))
        return rings[:3]
    return []


def centroid(ring):
    return [round(sum(p[0] for p in ring) / len(ring)),
            round(sum(p[1] for p in ring) / len(ring))]


def grid_thin(items, cell, key):
    """One item per grid cell; key(item) = (x, y, priority) higher priority wins."""
    best = {}
    for it in items:
        x, y, pri = key(it)
        c = (x // cell, y // cell)
        if c not in best or pri > best[c][0]:
            best[c] = (pri, it)
    return [v[1] for v in best.values()]


def bake_region(region):
    slug, bbox, origin = region["slug"], region["bbox"], region["origin"]
    lat0, lon0 = origin["lat"], origin["lon"]
    kx = 111320 * math.cos(math.radians(lat0))
    ky = 110540
    S, W, N, E = bbox

    def proj(lon, lat):
        return [round((lon - lon0) * kx), round((lat - lat0) * ky)]

    parcel_rings, addr_pts, sources_meta = [], [], []
    for src in REGION_SOURCES[slug]:
        sid, title, kind, endpoint, licence, restricted = src
        try:
            total, geoms = fetch(slug, src, bbox)
            err = None
        except Exception as e:
            total, geoms, err = 0, [], str(e)[:200]
            print(slug, sid, "FAILED", err, flush=True)
        kept_before = len(parcel_rings) + len(addr_pts)
        for g in geoms:
            if kind == "address":
                if g.get("type") == "Point":
                    lon, lat = g["coordinates"][:2]
                    if W <= lon <= E and S <= lat <= N:
                        addr_pts.append(proj(lon, lat))
                elif g.get("type") == "MultiPoint":
                    for lon, lat in [c[:2] for c in g["coordinates"]]:
                        if W <= lon <= E and S <= lat <= N:
                            addr_pts.append(proj(lon, lat))
            else:
                for ring in rings_of(g):
                    pts = [proj(c[0], c[1]) for c in ring if len(c) >= 2]
                    # drop consecutive duplicates
                    pts = [p for i, p in enumerate(pts) if i == 0 or p != pts[i - 1]]
                    if len(pts) >= 4:
                        if pts[0] != pts[-1]:
                            pts.append(pts[0])
                        parcel_rings.append(pts)
        sources_meta.append({
            "id": sid, "title": title, "kind": kind,
            "endpoint": ("https://openmaps.gov.bc.ca/geo/pub/WHSE_CADASTRE.PMBC_PARCEL_FABRIC_POLY_SVW/ows"
                         if endpoint == "BCWFS" else endpoint),
            "licence": licence, "distributionRestricted": restricted,
            "featuresInBbox": total, "featuresFetched": len(geoms),
            **({"error": err} if err else {}),
        })

    # address points: grid-thin to a 90 KB share
    addr_cell = 10
    while True:
        pts = grid_thin(addr_pts, addr_cell, lambda p: (p[0], p[1], 0)) if addr_pts else []
        size = len(json.dumps(pts, separators=(",", ":"))) + 42 * len(pts)
        if size <= 90_000 or addr_cell > 640:
            break
        addr_cell *= 2
    addr_points = [{"t": "addresses", "k": "address", "p": p} for p in pts]
    addr_bytes = len(json.dumps(addr_points, separators=(",", ":")))

    # parcel rings: simplify, then grid-thin, then centroid fallback
    parcel_target = TARGET - addr_bytes - 4000
    tol, cell = 3.0, 0
    while True:
        lines = []
        for ring in parcel_rings:
            simp = dp(ring, tol)
            if len(simp) >= 4:
                if simp[0] != simp[-1]:
                    simp = simp + [simp[0]]
                lines.append(simp)
        if cell:
            lines = grid_thin(lines, cell,
                              lambda r: (centroid(r)[0], centroid(r)[1], len(r)))
        size = len(json.dumps(lines, separators=(",", ":"))) + 30 * len(lines)
        if size <= parcel_target:
            break
        if tol < 12:
            tol *= 1.8
        elif cell == 0:
            cell = 25
        elif cell < 800:
            cell *= 2
        else:
            break
    parcel_lines = [{"t": "parcels", "k": "parcel", "p": r} for r in lines]
    parcel_points = []
    # if rings alone still blow the budget, publish centroids instead
    if len(json.dumps(parcel_lines, separators=(",", ":"))) > parcel_target:
        cents = [centroid(r) for r in lines]
        ccell = 25
        while len(json.dumps(cents, separators=(",", ":"))) > parcel_target and ccell <= 1600:
            cents = grid_thin(cents, ccell, lambda p: (p[0], p[1], 0))
            ccell *= 2
        parcel_lines = []
        parcel_points = [{"t": "parcels", "k": "parcel-centroid", "p": p} for p in cents]

    points = addr_points + parcel_points
    data = {
        "slug": slug, "bbox": bbox, "origin": origin,
        "counts": {"parcels": len(parcel_lines),
                   "parcelCentroids": len(parcel_points),
                   "addresses": len(addr_points)},
        "lines": parcel_lines, "points": points,
        "sources": sources_meta,
    }
    blob = json.dumps(data, separators=(",", ":")).encode()
    assert len(blob) <= BUDGET, (slug, len(blob))
    (ROOT / "data" / f"{slug}.json").write_bytes(blob)
    print(slug, "bytes", len(blob), data["counts"], "tol", round(tol, 1), "cell", cell, flush=True)
    return {"slug": slug, "file": f"data/{slug}.json", "bytes": len(blob),
            "bbox": bbox, "origin": origin, "counts": data["counts"],
            "simplifyToleranceM": round(tol, 1), "gridCellM": cell,
            "sources": sources_meta}


def main():
    regions = json.loads((ROOT / "tools/regions.json").read_text())
    only = sys.argv[1:] or None
    if only:
        regions = [r for r in regions if r["slug"] in only]
    with ThreadPoolExecutor(max_workers=4) as ex:
        entries = list(ex.map(bake_region, regions))
    entries.sort(key=lambda e: e["slug"])
    if only:
        print("partial bake:", [e["slug"] for e in entries])
        return
    index = {
        "title": "Hollow March parcels — provenance manifest",
        "shape": "{slug,bbox,origin{lat,lon},counts,lines[{t:theme,k:kind,p:[[x,y]...]}],points[{t,k,p:[x,y]}],sources}; local metres from origin, x east, y north; parcel polygons as simplified closed rings in lines (t=parcels,k=parcel), address points in points (t=addresses,k=address), parcel centroids in points (t=parcels,k=parcel-centroid) where polygons would exceed the budget; matches HOLLOW-MARCH-UTILITIES data shape",
        "byteBudgetPerRegion": BUDGET,
        "method": "Jurisdictional parcel/address services from the funnel catalogue where they intersect a region bbox (WaTech statewide parcels WA; ParcelMap BC WFS; Nevada state-compiled county parcels; UGRC statewide parcels + address points UT; GeoYukon surveyed land parcels + civic address points; Kenai Peninsula and Alaska DNR Juneau borough parcels; Oregon Metro RLIS taxlots/address file at the Clackamas edge), plus county services where the catalogue has no intersecting source (Marion and Clatsop counties OR, Mono County CA, Twin Falls County ID). Dense sources stride-sampled by feature id before fetch; Douglas-Peucker simplification with escalating tolerance; grid thinning (one feature per cell, largest ring kept, cell escalates) to keep spatial spread within budget. Licence and restriction flags recorded per source as in the catalogue/layer document.",
        "regions": entries,
        "unfetchableOrNoIntersect": UNFETCHABLE,
    }
    (ROOT / "index.json").write_text(json.dumps(index, indent=1))
    print("regions", len(entries), "total bytes", sum(e["bytes"] for e in entries))


if __name__ == "__main__":
    main()
