"""
HealthPrice Platform — FastAPI Backend
OPD (Outpatient) + IPD (Inpatient) dynamic pricing.
Embeds sklearn model for risk/cost prediction.
Includes Airflow DAG trigger endpoint for retraining.
"""

import os
import re
import time
import logging
import hashlib
from datetime import datetime, timezone
from contextlib import asynccontextmanager
from typing import Optional, List

import joblib
import numpy as np
from fastapi import FastAPI, HTTPException, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field, field_validator
import asyncpg

from app.products import get_products_for_country, get_available_countries, COUNTRY_PRODUCTS

# ─── Logging ─────────────────────────────────────────────────────────────────
logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO"),
    format="%(asctime)s │ %(levelname)-7s │ %(message)s",
    datefmt="%H:%M:%S",
)
log = logging.getLogger("opd")

# ─── Config ──────────────────────────────────────────────────────────────────
def _parse_db_url(url: str) -> dict:
    """Parse PostgreSQL URL into keyword args for asyncpg (handles Supabase pooler format)."""
    if not url:
        return {}
    url = url.strip()
    url_body = re.sub(r'^postgresql(\+\w+)?://', '', url)
    url_body = re.sub(r'^postgres://', '', url_body)
    m = re.match(r'^([^:]+):(.+)@([^:/@]+):(\d+)/(.+)$', url_body)
    if m:
        return {"user": m.group(1), "password": m.group(2), "host": m.group(3),
                "port": int(m.group(4)), "database": m.group(5)}
    m = re.match(r'^([^:]+):(.+)@([^:/@]+)/(.+)$', url_body)
    if m:
        return {"user": m.group(1), "password": m.group(2), "host": m.group(3),
                "port": 5432, "database": m.group(4)}
    return {}

_raw_db_url = os.getenv("DATABASE_URL", "")
_db_params = _parse_db_url(_raw_db_url)
MODEL_PATH = os.getenv("MODEL_PATH", "models/opd_cost_model.pkl")
ALLOWED_ORIGINS = os.getenv("ALLOWED_ORIGINS", "*").split(",")
AIRFLOW_BASE_URL = os.getenv("AIRFLOW_BASE_URL", "http://localhost:8080")

if _raw_db_url:
    log.info(f"DATABASE_URL found ({len(_raw_db_url)} chars)")
    if _db_params:
        log.info(f"Parsed DB: user={_db_params['user']}, host={_db_params['host']}, port={_db_params['port']}")
    else:
        log.warning(f"DATABASE_URL present but could not parse: {_raw_db_url[:60]}...")
else:
    log.warning("DATABASE_URL not set — using fallback rates")

# ─── Global state ────────────────────────────────────────────────────────────
db_pool: Optional[asyncpg.Pool] = None
model = None
model_version = "v1.0.0"

# ─── Startup / Shutdown ─────────────────────────────────────────────────────
@asynccontextmanager
async def lifespan(app: FastAPI):
    global db_pool, model, model_version

    # Load ML model
    try:
        model = joblib.load(MODEL_PATH)
        model_version = getattr(model, "_opd_version", "v1.0.0")
        log.info(f"Model loaded: {MODEL_PATH} ({model_version})")
    except Exception as e:
        log.warning(f"Model load failed: {e} — using fallback rules")
        model = None

    # Connect to database
    if _db_params:
        log.info(f"Connecting to DB: {_db_params['host']}:{_db_params['port']}/{_db_params['database']}...")
        try:
            db_pool = await asyncpg.create_pool(
                host=_db_params["host"], port=_db_params["port"],
                user=_db_params["user"], password=_db_params["password"],
                database=_db_params["database"],
                min_size=1, max_size=5, command_timeout=10, timeout=10, ssl="require",
            )
            log.info("Database connected")
        except Exception as e:
            log.warning(f"Database connection failed: {e} — using fallback rates")
            db_pool = None
    else:
        log.warning("No database configured — using fallback rates")

    yield

    if db_pool:
        await db_pool.close()
        log.info("Database pool closed")


app = FastAPI(
    title="HealthPrice Platform API",
    description="OPD + IPD Dynamic Pricing — outpatient visits, inpatient admissions, annual plans, and packages",
    version="2.0.0",
    lifespan=lifespan,
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=ALLOWED_ORIGINS,
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)


# ══════════════════════════════════════════════════════════════════════════════
# SCHEMAS
# ══════════════════════════════════════════════════════════════════════════════

VALID_SERVICE_TYPES = ["general_consultation", "specialist_visit", "lab_test", "minor_procedure"]
VALID_SPECIALTIES = [
    "General Practice", "Internal Medicine", "Cardiology", "Orthopedics",
    "Dermatology", "ENT", "Ophthalmology", "Neurology", "Pediatrics",
    "Gynecology", "Urology", "Gastroenterology",
]
VALID_LAB_TESTS = [
    "Complete Blood Count", "Blood Chemistry Panel", "Urinalysis",
    "Lipid Panel", "Thyroid Function", "HbA1c", "Liver Function",
    "Kidney Function", "X-Ray", "Ultrasound", "ECG", "CT Scan", "MRI",
]
VALID_PROCEDURES = [
    "Wound Care", "Minor Excision", "Joint Injection", "Abscess Drainage",
    "Endoscopy", "Colonoscopy", "Biopsy", "Cast Application",
    "Fracture Reduction", "Foreign Body Removal",
]
VALID_REGIONS = ["Phnom Penh", "Siem Reap", "Battambang", "Sihanoukville", "Kampong Cham", "Rural Areas"]
VALID_FACILITY = ["Public Hospital", "Private Hospital", "Clinic", "Specialist Center"]

class VisitPricingRequest(BaseModel):
    """Per-visit pricing request."""
    service_type: str = Field(..., description="general_consultation | specialist_visit | lab_test | minor_procedure")
    age: int = Field(..., ge=0, le=100)
    gender: str = Field(..., description="Male / Female / Other")
    region: str = Field(...)
    facility_type: str = Field("Private Hospital")
    specialty: Optional[str] = Field(None, description="Required for specialist_visit")
    lab_tests: Optional[List[str]] = Field(None, description="Required for lab_test")
    procedure: Optional[str] = Field(None, description="Required for minor_procedure")
    has_insurance: bool = Field(False)
    chronic_conditions: int = Field(0, ge=0, le=10, description="Number of chronic conditions")

    @field_validator("service_type")
    @classmethod
    def val_service(cls, v):
        v = v.strip().lower()
        if v not in VALID_SERVICE_TYPES:
            raise ValueError(f"Must be one of: {VALID_SERVICE_TYPES}")
        return v

    @field_validator("gender")
    @classmethod
    def val_gender(cls, v):
        v = v.strip().title()
        if v not in ("Male", "Female", "Other"):
            raise ValueError("Must be Male, Female, or Other")
        return v

    @field_validator("region")
    @classmethod
    def val_region(cls, v):
        v = v.strip().title()
        if v not in VALID_REGIONS:
            raise ValueError(f"Must be one of: {VALID_REGIONS}")
        return v


class AnnualPlanRequest(BaseModel):
    """Annual OPD insurance plan pricing."""
    age: int = Field(..., ge=0, le=100)
    gender: str = Field(...)
    region: str = Field(...)
    plan_tier: str = Field(..., description="Essential / Plus / Premium")
    chronic_conditions: int = Field(0, ge=0, le=10)
    family_size: int = Field(1, ge=1, le=10)

    @field_validator("plan_tier")
    @classmethod
    def val_tier(cls, v):
        v = v.strip().title()
        if v not in ("Essential", "Plus", "Premium"):
            raise ValueError("Must be Essential, Plus, or Premium")
        return v

    @field_validator("gender")
    @classmethod
    def val_gender(cls, v):
        v = v.strip().title()
        if v not in ("Male", "Female", "Other"):
            raise ValueError("Must be Male, Female, or Other")
        return v

    @field_validator("region")
    @classmethod
    def val_region(cls, v):
        v = v.strip().title()
        if v not in VALID_REGIONS:
            raise ValueError(f"Must be one of: {VALID_REGIONS}")
        return v


class PackageRequest(BaseModel):
    """Bundled OPD package pricing."""
    package_type: str = Field(..., description="health_screening | chronic_care | maternity | executive_checkup")
    age: int = Field(..., ge=0, le=100)
    gender: str = Field(...)
    region: str = Field(...)
    add_ons: Optional[List[str]] = Field(None, description="Additional services to bundle")

    @field_validator("gender")
    @classmethod
    def val_gender(cls, v):
        return v.strip().title()

    @field_validator("region")
    @classmethod
    def val_region(cls, v):
        return v.strip().title()


# ══════════════════════════════════════════════════════════════════════════════
# FALLBACK RATE TABLES
# ══════════════════════════════════════════════════════════════════════════════

BASE_VISIT_COSTS = {
    "general_consultation": 25.00,
    "specialist_visit": 55.00,
    "lab_test": 0,  # depends on tests selected
    "minor_procedure": 0,  # depends on procedure
}

SPECIALTY_COSTS = {
    "General Practice": 25, "Internal Medicine": 40, "Cardiology": 65,
    "Orthopedics": 60, "Dermatology": 45, "ENT": 50, "Ophthalmology": 55,
    "Neurology": 70, "Pediatrics": 35, "Gynecology": 50, "Urology": 55,
    "Gastroenterology": 60,
}

LAB_TEST_COSTS = {
    "Complete Blood Count": 15, "Blood Chemistry Panel": 25, "Urinalysis": 10,
    "Lipid Panel": 20, "Thyroid Function": 30, "HbA1c": 18, "Liver Function": 22,
    "Kidney Function": 22, "X-Ray": 35, "Ultrasound": 50, "ECG": 25,
    "CT Scan": 150, "MRI": 280,
}

PROCEDURE_COSTS = {
    "Wound Care": 40, "Minor Excision": 120, "Joint Injection": 80,
    "Abscess Drainage": 90, "Endoscopy": 250, "Colonoscopy": 300,
    "Biopsy": 180, "Cast Application": 70, "Fracture Reduction": 200,
    "Foreign Body Removal": 60,
}

ANNUAL_PLAN_BASE = {
    "Essential": {"base": 180, "visits": 12, "lab_allowance": 100, "procedure_allowance": 0},
    "Plus":      {"base": 380, "visits": 24, "lab_allowance": 300, "procedure_allowance": 200},
    "Premium":   {"base": 650, "visits": 999, "lab_allowance": 800, "procedure_allowance": 600},
}

PACKAGE_BASE = {
    "health_screening":  {"name": "Health Screening",  "base": 120, "includes": ["CBC", "Chemistry", "Lipid", "Urinalysis", "ECG", "Consultation"]},
    "chronic_care":      {"name": "Chronic Care (6mo)", "base": 280, "includes": ["6 consultations", "HbA1c x3", "Kidney/Liver function x2", "Medication review"]},
    "maternity":         {"name": "Maternity OPD",      "base": 450, "includes": ["12 prenatal visits", "3 ultrasounds", "Lab panel x3", "Nutrition counseling"]},
    "executive_checkup": {"name": "Executive Checkup",  "base": 350, "includes": ["Full blood panel", "ECG", "Chest X-Ray", "Ultrasound", "Specialist consult x2"]},
}

REGION_FACTORS = {
    "Phnom Penh": 1.20, "Siem Reap": 1.05, "Battambang": 0.90,
    "Sihanoukville": 1.10, "Kampong Cham": 0.85, "Rural Areas": 0.75,
}

FACILITY_FACTORS = {
    "Public Hospital": 0.60, "Private Hospital": 1.00, "Clinic": 0.80, "Specialist Center": 1.25,
}

GENDER_FACTORS = {"Male": 1.00, "Female": 1.02, "Other": 1.00}


# ══════════════════════════════════════════════════════════════════════════════
# PRICING ENGINE
# ══════════════════════════════════════════════════════════════════════════════

def _age_factor(age: int) -> float:
    if age <= 5: return 1.15
    if age <= 17: return 0.90
    if age <= 30: return 0.95
    if age <= 45: return 1.00
    if age <= 60: return 1.15
    return 1.35

def _chronic_factor(n: int) -> float:
    return 1.0 + n * 0.08

def _predict_cost_multiplier(age, gender, region, service_type, chronic, facility):
    """Use ML model if available, else deterministic factors."""
    if model is not None:
        try:
            gender_enc = {"Male": 0, "Female": 1, "Other": 2}.get(gender, 2)
            region_enc = {r: i for i, r in enumerate(VALID_REGIONS)}.get(region, 0)
            service_enc = {s: i for i, s in enumerate(VALID_SERVICE_TYPES)}.get(service_type, 0)
            facility_enc = {f: i for i, f in enumerate(VALID_FACILITY)}.get(facility, 1)
            features = np.array([[age, gender_enc, region_enc, service_enc, chronic, facility_enc]])
            pred = model.predict(features)[0]
            return round(float(np.clip(pred, 0.50, 2.50)), 3)
        except Exception as e:
            log.warning(f"Model prediction failed: {e}")

    return round(
        _age_factor(age)
        * GENDER_FACTORS.get(gender, 1.0)
        * REGION_FACTORS.get(region, 1.0)
        * FACILITY_FACTORS.get(facility, 1.0)
        * _chronic_factor(chronic),
        3
    )


def _quote_id(prefix: str) -> str:
    ts = datetime.now(timezone.utc)
    raw = f"{prefix}{ts.isoformat()}{time.monotonic()}"
    return f"{prefix}-{ts.strftime('%Y%m%d')}-{hashlib.sha256(raw.encode()).hexdigest()[:8].upper()}"


async def _log_quote(quote_id, request_type, input_data, total, breakdown):
    if not db_pool:
        return
    try:
        import json
        await db_pool.execute(
            """INSERT INTO opd_quote_log (quote_ref, request_type, input_json, total_cost, breakdown_json, model_version)
               VALUES ($1, $2, $3::jsonb, $4, $5::jsonb, $6)""",
            quote_id, request_type, json.dumps(input_data), total, json.dumps(breakdown), model_version,
        )
    except Exception as e:
        log.warning(f"Failed to log quote: {e}")


# ══════════════════════════════════════════════════════════════════════════════
# ENDPOINTS
# ══════════════════════════════════════════════════════════════════════════════

@app.get("/health")
async def health():
    return {
        "status": "healthy",
        "service": "OPD Pricing Platform",
        "model_loaded": model is not None,
        "model_version": model_version,
        "database_connected": db_pool is not None,
        "timestamp": datetime.now(timezone.utc).isoformat(),
    }


# ─── Per-Visit Pricing ──────────────────────────────────────────────────────
@app.post("/api/v1/price/visit")
async def price_visit(req: VisitPricingRequest):
    start = time.monotonic()

    # Base cost
    if req.service_type == "general_consultation":
        base = BASE_VISIT_COSTS["general_consultation"]
        service_detail = "General Consultation"
    elif req.service_type == "specialist_visit":
        spec = req.specialty or "Internal Medicine"
        base = SPECIALTY_COSTS.get(spec, 55)
        service_detail = f"Specialist: {spec}"
    elif req.service_type == "lab_test":
        tests = req.lab_tests or ["Complete Blood Count"]
        base = sum(LAB_TEST_COSTS.get(t, 20) for t in tests)
        service_detail = f"Lab: {', '.join(tests)}"
    elif req.service_type == "minor_procedure":
        proc = req.procedure or "Wound Care"
        base = PROCEDURE_COSTS.get(proc, 60)
        service_detail = f"Procedure: {proc}"
    else:
        base = 30

    # Cost multiplier
    multiplier = _predict_cost_multiplier(
        req.age, req.gender, req.region, req.service_type,
        req.chronic_conditions, req.facility_type
    )

    total = round(base * multiplier, 2)
    insurance_discount = round(total * 0.30, 2) if req.has_insurance else 0
    final = round(total - insurance_discount, 2)

    breakdown = {
        "base_cost": base,
        "cost_multiplier": multiplier,
        "age_factor": _age_factor(req.age),
        "region_factor": REGION_FACTORS.get(req.region, 1.0),
        "facility_factor": FACILITY_FACTORS.get(req.facility_type, 1.0),
        "chronic_factor": _chronic_factor(req.chronic_conditions),
        "subtotal": total,
        "insurance_discount": insurance_discount,
    }

    quote_id = _quote_id("VIS")
    await _log_quote(quote_id, "visit", req.model_dump(), final, breakdown)
    elapsed = round((time.monotonic() - start) * 1000, 1)
    log.info(f"Visit {quote_id} | {service_detail} | ${final} | {elapsed}ms")

    return {
        "quote_id": quote_id,
        "service_type": req.service_type,
        "service_detail": service_detail,
        "base_cost": base,
        "cost_multiplier": multiplier,
        "subtotal": total,
        "insurance_discount": insurance_discount,
        "final_cost": final,
        "model_version": model_version,
        "breakdown": breakdown,
        "calculated_at": datetime.now(timezone.utc).isoformat(),
    }


# ─── Annual Plan Pricing ────────────────────────────────────────────────────
@app.post("/api/v1/price/annual-plan")
async def price_annual_plan(req: AnnualPlanRequest):
    start = time.monotonic()

    plan = ANNUAL_PLAN_BASE.get(req.plan_tier, ANNUAL_PLAN_BASE["Essential"])
    base = plan["base"]

    multiplier = _predict_cost_multiplier(
        req.age, req.gender, req.region, "general_consultation",
        req.chronic_conditions, "Private Hospital"
    )

    family_factor = 1.0 + (req.family_size - 1) * 0.65
    annual = round(base * multiplier * family_factor, 2)
    monthly = round(annual / 12, 2)

    breakdown = {
        "plan_base": base,
        "cost_multiplier": multiplier,
        "family_factor": round(family_factor, 2),
        "family_size": req.family_size,
        "visits_included": plan["visits"],
        "lab_allowance": plan["lab_allowance"],
        "procedure_allowance": plan["procedure_allowance"],
        "age_factor": _age_factor(req.age),
        "region_factor": REGION_FACTORS.get(req.region, 1.0),
        "chronic_factor": _chronic_factor(req.chronic_conditions),
    }

    quote_id = _quote_id("ANN")
    await _log_quote(quote_id, "annual_plan", req.model_dump(), annual, breakdown)
    elapsed = round((time.monotonic() - start) * 1000, 1)
    log.info(f"Annual {quote_id} | {req.plan_tier} x{req.family_size} | ${annual}/yr | {elapsed}ms")

    return {
        "quote_id": quote_id,
        "plan_tier": req.plan_tier,
        "annual_premium": annual,
        "monthly_premium": monthly,
        "cost_multiplier": multiplier,
        "model_version": model_version,
        "plan_benefits": plan,
        "breakdown": breakdown,
        "calculated_at": datetime.now(timezone.utc).isoformat(),
    }


# ─── Package Pricing ────────────────────────────────────────────────────────
@app.post("/api/v1/price/package")
async def price_package(req: PackageRequest):
    start = time.monotonic()

    pkg = PACKAGE_BASE.get(req.package_type, PACKAGE_BASE["health_screening"])
    base = pkg["base"]

    multiplier = _predict_cost_multiplier(
        req.age, req.gender, req.region, "general_consultation", 0, "Private Hospital"
    )

    addon_cost = 0
    addon_details = []
    if req.add_ons:
        for addon in req.add_ons:
            cost = LAB_TEST_COSTS.get(addon, PROCEDURE_COSTS.get(addon, 30))
            addon_cost += cost * 0.85  # 15% bundle discount
            addon_details.append({"name": addon, "cost": round(cost * 0.85, 2)})

    total = round((base + addon_cost) * multiplier, 2)

    breakdown = {
        "package_base": base,
        "cost_multiplier": multiplier,
        "addon_cost": round(addon_cost, 2),
        "addon_details": addon_details,
        "region_factor": REGION_FACTORS.get(req.region, 1.0),
        "age_factor": _age_factor(req.age),
    }

    quote_id = _quote_id("PKG")
    await _log_quote(quote_id, "package", req.model_dump(), total, breakdown)
    elapsed = round((time.monotonic() - start) * 1000, 1)
    log.info(f"Package {quote_id} | {pkg['name']} | ${total} | {elapsed}ms")

    return {
        "quote_id": quote_id,
        "package_name": pkg["name"],
        "package_includes": pkg["includes"],
        "base_cost": base,
        "addon_total": round(addon_cost, 2),
        "cost_multiplier": multiplier,
        "total_cost": total,
        "model_version": model_version,
        "breakdown": breakdown,
        "calculated_at": datetime.now(timezone.utc).isoformat(),
    }


# ══════════════════════════════════════════════════════════════════════════════
# IPD (INPATIENT) — SCHEMAS
# ══════════════════════════════════════════════════════════════════════════════

VALID_WARD_TYPES = ["General Ward", "Semi-Private", "Private Room", "ICU", "NICU"]
VALID_SURGERIES = [
    "Appendectomy", "Hernia Repair", "Cholecystectomy", "C-Section",
    "Knee Replacement", "Hip Replacement", "Cardiac Bypass", "Angioplasty",
    "Spinal Fusion", "Hysterectomy", "Tonsillectomy", "Cataract Surgery",
]

class IPDAdmissionRequest(BaseModel):
    """Per-admission pricing request."""
    age: int = Field(..., ge=0, le=100)
    gender: str = Field(...)
    region: str = Field(...)
    ward_type: str = Field("Private Room")
    surgery_type: Optional[str] = Field(None, description="Surgery name, or empty for medical admission")
    los_days: int = Field(3, ge=1, le=60, description="Length of stay in days")
    comorbidities: int = Field(0, ge=0, le=10)
    has_insurance: bool = Field(False)

    @field_validator("gender")
    @classmethod
    def val_gender(cls, v):
        v = v.strip().title()
        if v not in ("Male", "Female", "Other"):
            raise ValueError("Must be Male, Female, or Other")
        return v

    @field_validator("region")
    @classmethod
    def val_region(cls, v):
        v = v.strip().title()
        if v not in VALID_REGIONS:
            raise ValueError(f"Must be one of: {VALID_REGIONS}")
        return v

    @field_validator("ward_type")
    @classmethod
    def val_ward(cls, v):
        v = v.strip()
        if v not in VALID_WARD_TYPES:
            raise ValueError(f"Must be one of: {VALID_WARD_TYPES}")
        return v


class IPDAnnualPlanRequest(BaseModel):
    """Annual IPD insurance plan pricing."""
    age: int = Field(..., ge=0, le=100)
    gender: str = Field(...)
    region: str = Field(...)
    plan_tier: str = Field(..., description="Standard / Enhanced / Elite")
    comorbidities: int = Field(0, ge=0, le=10)
    family_size: int = Field(1, ge=1, le=10)

    @field_validator("plan_tier")
    @classmethod
    def val_tier(cls, v):
        v = v.strip().title()
        if v not in ("Standard", "Enhanced", "Elite"):
            raise ValueError("Must be Standard, Enhanced, or Elite")
        return v

    @field_validator("gender")
    @classmethod
    def val_gender(cls, v):
        return v.strip().title()

    @field_validator("region")
    @classmethod
    def val_region(cls, v):
        v = v.strip().title()
        if v not in VALID_REGIONS:
            raise ValueError(f"Must be one of: {VALID_REGIONS}")
        return v


class IPDPackageRequest(BaseModel):
    """Bundled IPD surgical package pricing."""
    package_type: str = Field(..., description="maternity_delivery | cardiac_care | orthopedic | general_surgery")
    age: int = Field(..., ge=0, le=100)
    gender: str = Field(...)
    region: str = Field(...)

    @field_validator("gender")
    @classmethod
    def val_gender(cls, v):
        return v.strip().title()

    @field_validator("region")
    @classmethod
    def val_region(cls, v):
        return v.strip().title()


# ══════════════════════════════════════════════════════════════════════════════
# IPD — RATE TABLES
# ══════════════════════════════════════════════════════════════════════════════

WARD_DAILY_RATE = 150  # base daily rate before ward multiplier

WARD_FACTORS = {
    "General Ward": 1.00, "Semi-Private": 1.60, "Private Room": 2.20,
    "ICU": 4.50, "NICU": 5.00,
}

SURGERY_COSTS = {
    "Appendectomy": 1200, "Hernia Repair": 1500, "Cholecystectomy": 1800,
    "C-Section": 2200, "Knee Replacement": 8500, "Hip Replacement": 9000,
    "Cardiac Bypass": 15000, "Angioplasty": 6000, "Spinal Fusion": 12000,
    "Hysterectomy": 3500, "Tonsillectomy": 800, "Cataract Surgery": 1200,
}

IPD_ANNUAL_PLANS = {
    "Standard": {"base": 800, "room": "General Ward", "surgery_limit": 5000, "icu_days": 3, "annual_limit": 15000},
    "Enhanced": {"base": 1600, "room": "Semi-Private", "surgery_limit": 15000, "icu_days": 7, "annual_limit": 40000},
    "Elite":    {"base": 3200, "room": "Private Room", "surgery_limit": 50000, "icu_days": 14, "annual_limit": 100000},
}

IPD_PACKAGES = {
    "maternity_delivery": {
        "name": "Maternity & Delivery",
        "base": 2800,
        "includes": ["Normal/C-Section delivery", "3-night stay", "Newborn care", "Anesthesia", "Lab work"],
    },
    "cardiac_care": {
        "name": "Cardiac Care",
        "base": 5500,
        "includes": ["Angioplasty or bypass", "5-night ICU", "Post-op monitoring", "Cardiac rehab (4 sessions)", "All diagnostics"],
    },
    "orthopedic": {
        "name": "Joint Replacement",
        "base": 7000,
        "includes": ["Knee or hip replacement", "Implant cost", "5-night stay", "Physiotherapy (10 sessions)", "Follow-up visits x3"],
    },
    "general_surgery": {
        "name": "General Surgery",
        "base": 2000,
        "includes": ["Appendectomy/hernia/cholecystectomy", "2-night stay", "Anesthesia", "Post-op care", "Follow-up visit"],
    },
}


def _ipd_comorbidity_factor(n: int) -> float:
    """Comorbidities have a larger impact on inpatient costs than outpatient."""
    return 1.0 + n * 0.10


def _ipd_los_factor(days: int) -> float:
    """Longer stays get a slight per-day discount (economies of scale)."""
    if days <= 2:
        return 1.0
    if days <= 7:
        return 0.95
    if days <= 14:
        return 0.90
    return 0.85


def _predict_ipd_multiplier(age, gender, region, ward, comorbidities, los_days):
    """
    Use the OPD ML model as a base multiplier (same risk factors apply),
    then layer IPD-specific adjustments on top.
    In production, you'd train a separate IPD model.
    """
    # Base multiplier from ML model or fallback
    base_mult = _predict_cost_multiplier(
        age, gender, region, "minor_procedure", comorbidities, "Private Hospital"
    )
    # Layer IPD-specific factors
    ipd_adjustment = _ipd_comorbidity_factor(comorbidities) / (1.0 + comorbidities * 0.08)  # replace OPD chronic factor with IPD
    los_adj = _ipd_los_factor(los_days)
    return round(base_mult * ipd_adjustment * los_adj, 3)


# ══════════════════════════════════════════════════════════════════════════════
# IPD — ENDPOINTS
# ══════════════════════════════════════════════════════════════════════════════

# ─── Per-Admission Pricing ───────────────────────────────────────────────────
@app.post("/api/v1/price/ipd/admission")
async def price_ipd_admission(req: IPDAdmissionRequest):
    start = time.monotonic()

    # Ward cost
    ward_factor = WARD_FACTORS.get(req.ward_type, 1.0)
    daily_rate = round(WARD_DAILY_RATE * ward_factor, 2)
    room_cost = daily_rate * req.los_days

    # Surgery cost
    surgery_cost = 0
    surgery_name = "Medical admission (no surgery)"
    if req.surgery_type and req.surgery_type in SURGERY_COSTS:
        surgery_cost = SURGERY_COSTS[req.surgery_type]
        surgery_name = req.surgery_type

    base_cost = room_cost + surgery_cost

    # Risk multiplier
    multiplier = _predict_ipd_multiplier(
        req.age, req.gender, req.region, req.ward_type,
        req.comorbidities, req.los_days
    )

    subtotal = round(base_cost * multiplier, 2)
    insurance_discount = round(subtotal * 0.25, 2) if req.has_insurance else 0
    final = round(subtotal - insurance_discount, 2)

    breakdown = {
        "daily_rate": daily_rate,
        "los_days": req.los_days,
        "room_cost": round(room_cost, 2),
        "surgery_cost": surgery_cost,
        "ward_factor": ward_factor,
        "age_factor": _age_factor(req.age),
        "region_factor": REGION_FACTORS.get(req.region, 1.0),
        "comorbidity_factor": _ipd_comorbidity_factor(req.comorbidities),
        "los_factor": _ipd_los_factor(req.los_days),
    }

    quote_id = _quote_id("IPD")
    await _log_quote(quote_id, "ipd_admission", req.model_dump(), final, breakdown)
    elapsed = round((time.monotonic() - start) * 1000, 1)
    log.info(f"IPD Admission {quote_id} | {req.ward_type} {req.los_days}d {surgery_name} | ${final:,.2f} | {elapsed}ms")

    return {
        "quote_id": quote_id,
        "admission_type": "surgical" if surgery_cost > 0 else "medical",
        "surgery_name": surgery_name,
        "ward_type": req.ward_type,
        "base_cost": round(base_cost, 2),
        "cost_multiplier": multiplier,
        "subtotal": subtotal,
        "insurance_discount": insurance_discount,
        "final_cost": final,
        "model_version": model_version,
        "breakdown": breakdown,
        "calculated_at": datetime.now(timezone.utc).isoformat(),
    }


# ─── Annual IPD Plan Pricing ────────────────────────────────────────────────
@app.post("/api/v1/price/ipd/annual-plan")
async def price_ipd_annual_plan(req: IPDAnnualPlanRequest):
    start = time.monotonic()

    plan = IPD_ANNUAL_PLANS.get(req.plan_tier, IPD_ANNUAL_PLANS["Standard"])
    base = plan["base"]

    multiplier = _predict_ipd_multiplier(
        req.age, req.gender, req.region, plan["room"],
        req.comorbidities, 5  # assume avg 5-day stay for plan pricing
    )

    family_factor = 1.0 + (req.family_size - 1) * 0.70  # IPD family factor higher than OPD
    annual = round(base * multiplier * family_factor, 2)
    monthly = round(annual / 12, 2)

    breakdown = {
        "plan_base": base,
        "cost_multiplier": multiplier,
        "family_factor": round(family_factor, 2),
        "family_size": req.family_size,
        "age_factor": _age_factor(req.age),
        "region_factor": REGION_FACTORS.get(req.region, 1.0),
        "comorbidity_factor": _ipd_comorbidity_factor(req.comorbidities),
    }

    quote_id = _quote_id("IPA")
    await _log_quote(quote_id, "ipd_annual_plan", req.model_dump(), annual, breakdown)
    elapsed = round((time.monotonic() - start) * 1000, 1)
    log.info(f"IPD Annual {quote_id} | {req.plan_tier} x{req.family_size} | ${annual:,.2f}/yr | {elapsed}ms")

    return {
        "quote_id": quote_id,
        "plan_tier": req.plan_tier,
        "annual_premium": annual,
        "monthly_premium": monthly,
        "cost_multiplier": multiplier,
        "model_version": model_version,
        "plan_benefits": plan,
        "breakdown": breakdown,
        "calculated_at": datetime.now(timezone.utc).isoformat(),
    }


# ─── IPD Package Pricing ────────────────────────────────────────────────────
@app.post("/api/v1/price/ipd/package")
async def price_ipd_package(req: IPDPackageRequest):
    start = time.monotonic()

    pkg = IPD_PACKAGES.get(req.package_type, IPD_PACKAGES["general_surgery"])
    base = pkg["base"]

    multiplier = _predict_ipd_multiplier(
        req.age, req.gender, req.region, "Private Room", 0, 3
    )

    total = round(base * multiplier, 2)

    breakdown = {
        "package_base": base,
        "cost_multiplier": multiplier,
        "age_factor": _age_factor(req.age),
        "region_factor": REGION_FACTORS.get(req.region, 1.0),
    }

    quote_id = _quote_id("IPK")
    await _log_quote(quote_id, "ipd_package", req.model_dump(), total, breakdown)
    elapsed = round((time.monotonic() - start) * 1000, 1)
    log.info(f"IPD Package {quote_id} | {pkg['name']} | ${total:,.2f} | {elapsed}ms")

    return {
        "quote_id": quote_id,
        "package_name": pkg["name"],
        "package_includes": pkg["includes"],
        "base_cost": base,
        "cost_multiplier": multiplier,
        "total_cost": total,
        "model_version": model_version,
        "breakdown": breakdown,
        "calculated_at": datetime.now(timezone.utc).isoformat(),
    }


# ─── Reference Data (OPD + IPD) ─────────────────────────────────────────────
@app.get("/api/v1/reference")
async def reference_data():
    return {
        "opd": {
            "service_types": VALID_SERVICE_TYPES,
            "specialties": VALID_SPECIALTIES,
            "lab_tests": {k: v for k, v in LAB_TEST_COSTS.items()},
            "procedures": {k: v for k, v in PROCEDURE_COSTS.items()},
            "plan_tiers": ANNUAL_PLAN_BASE,
            "packages": {k: {"name": v["name"], "base": v["base"], "includes": v["includes"]} for k, v in PACKAGE_BASE.items()},
        },
        "ipd": {
            "ward_types": WARD_FACTORS,
            "surgeries": SURGERY_COSTS,
            "plan_tiers": IPD_ANNUAL_PLANS,
            "packages": {k: {"name": v["name"], "base": v["base"], "includes": v["includes"]} for k, v in IPD_PACKAGES.items()},
        },
        "shared": {
            "regions": VALID_REGIONS,
            "facility_types": VALID_FACILITY,
            "region_factors": REGION_FACTORS,
        },
    }


@app.get("/api/v1/model-info")
async def model_info():
    return {
        "version": model_version,
        "type": type(model).__name__ if model else "FallbackRuleBased",
        "loaded": model is not None,
        "features": ["age", "gender", "region", "service_type", "chronic_conditions", "facility_type"],
        "output_range": [0.50, 2.50],
    }


# ─── Country & Product Catalog ───────────────────────────────────────────────
@app.get("/api/v1/countries")
async def list_countries():
    """List all supported countries with basic info."""
    return {"countries": get_available_countries()}


@app.get("/api/v1/products/{country}")
async def get_country_product_catalog(country: str):
    """Get full product catalog for a country (Cambodia or Vietnam)."""
    products = get_products_for_country(country)
    if not products:
        raise HTTPException(404, f"No products for country: {country}. Supported: cambodia, vietnam")
    return products


@app.get("/api/v1/products/{country}/regions")
async def get_country_regions(country: str):
    """Get regions and their pricing factors for a country."""
    products = get_products_for_country(country)
    if not products:
        raise HTTPException(404, f"Country not found: {country}")
    return {"country": products["country_name"], "regions": products["regions"]}


@app.get("/api/v1/products/{country}/{category}")
async def get_country_category_products(country: str, category: str):
    """Get products for a specific category (opd, ipd, optional) in a country."""
    data = get_products_for_country(country)
    if not data:
        raise HTTPException(404, f"Country not found: {country}")
    category = category.upper()
    filtered = {k: v for k, v in data["products"].items() if v.get("category", "").upper() == category}
    if not filtered:
        raise HTTPException(404, f"No {category} products for {country}")
    return {
        "country": data["country_name"],
        "category": category,
        "currency": data["currency"],
        "products": filtered,
    }


# ─── Airflow Integration ────────────────────────────────────────────────────
@app.post("/api/v1/admin/trigger-retrain")
async def trigger_retrain():
    """Trigger the Airflow retraining DAG (call from admin dashboard)."""
    import httpx
    try:
        async with httpx.AsyncClient() as client:
            resp = await client.post(
                f"{AIRFLOW_BASE_URL}/api/v1/dags/opd_retrain_pipeline/dagRuns",
                json={"conf": {"triggered_by": "api", "timestamp": datetime.now(timezone.utc).isoformat()}},
                auth=("airflow", os.getenv("AIRFLOW_PASSWORD", "airflow")),
                timeout=10,
            )
            if resp.status_code in (200, 201):
                return {"status": "triggered", "dag_run": resp.json()}
            else:
                return {"status": "failed", "detail": resp.text}
    except Exception as e:
        log.warning(f"Airflow trigger failed: {e}")
        return {"status": "unavailable", "detail": str(e)}


@app.get("/api/v1/admin/retrain-status")
async def retrain_status():
    """Check latest Airflow DAG run status."""
    import httpx
    try:
        async with httpx.AsyncClient() as client:
            resp = await client.get(
                f"{AIRFLOW_BASE_URL}/api/v1/dags/opd_retrain_pipeline/dagRuns?limit=5&order_by=-start_date",
                auth=("airflow", os.getenv("AIRFLOW_PASSWORD", "airflow")),
                timeout=10,
            )
            if resp.status_code == 200:
                runs = resp.json().get("dag_runs", [])
                return {"status": "ok", "recent_runs": [
                    {"run_id": r["dag_run_id"], "state": r["state"],
                     "start": r.get("start_date"), "end": r.get("end_date")}
                    for r in runs
                ]}
            return {"status": "error", "detail": resp.text}
    except Exception as e:
        return {"status": "unavailable", "detail": str(e)}


# ─── Dataset Upload & Retraining ─────────────────────────────────────────────

UPLOAD_DIR = os.getenv("UPLOAD_DIR", "/tmp/opd_uploads")
REQUIRED_COLUMNS = {"patient_age", "patient_gender", "region", "service_type", "facility_type", "chronic_count", "billed_amount"}
MAX_UPLOAD_SIZE_MB = 50

from fastapi import UploadFile, File, Form


@app.post("/api/v1/admin/upload-dataset")
async def upload_dataset(
    file: UploadFile = File(...),
    description: str = Form(""),
    auto_retrain: bool = Form(False),
):
    """
    Upload a CSV claims dataset. Steps:
    1. Validate file type and size
    2. Parse CSV and validate schema
    3. Run data quality checks
    4. Insert into opd_claims table (if DB connected)
    5. Optionally trigger retraining
    """
    import pandas as pd
    import io
    import json

    # 1. File validation
    if not file.filename.endswith(".csv"):
        raise HTTPException(400, "Only CSV files are accepted")

    contents = await file.read()
    size_mb = len(contents) / (1024 * 1024)
    if size_mb > MAX_UPLOAD_SIZE_MB:
        raise HTTPException(400, f"File too large ({size_mb:.1f} MB). Max is {MAX_UPLOAD_SIZE_MB} MB")

    log.info(f"Upload received: {file.filename} ({size_mb:.1f} MB)")

    # 2. Parse CSV
    try:
        df = pd.read_csv(io.BytesIO(contents))
    except Exception as e:
        raise HTTPException(400, f"Could not parse CSV: {e}")

    # 3. Schema validation
    missing_cols = REQUIRED_COLUMNS - set(df.columns)
    if missing_cols:
        return {
            "status": "rejected",
            "reason": "missing_columns",
            "detail": f"Missing required columns: {sorted(missing_cols)}",
            "required_columns": sorted(REQUIRED_COLUMNS),
            "found_columns": sorted(df.columns.tolist()),
            "template_url": "/api/v1/admin/dataset-template",
        }

    # 4. Data quality checks
    quality = {
        "total_rows": len(df),
        "null_rates": {col: round(df[col].isnull().mean(), 4) for col in REQUIRED_COLUMNS},
        "age_range": [int(df["patient_age"].min()), int(df["patient_age"].max())] if not df["patient_age"].isnull().all() else None,
        "amount_range": [float(df["billed_amount"].min()), float(df["billed_amount"].max())] if not df["billed_amount"].isnull().all() else None,
        "gender_distribution": df["patient_gender"].value_counts().to_dict() if "patient_gender" in df.columns else {},
        "service_distribution": df["service_type"].value_counts().to_dict() if "service_type" in df.columns else {},
        "region_distribution": df["region"].value_counts().to_dict() if "region" in df.columns else {},
    }

    issues = []
    if len(df) < 100:
        issues.append(f"Very few rows ({len(df)}). Recommend at least 500 for reliable training.")
    high_null = {k: v for k, v in quality["null_rates"].items() if v > 0.10}
    if high_null:
        issues.append(f"High null rates: {high_null}")
    if quality["amount_range"] and quality["amount_range"][0] < 0:
        issues.append("Negative billed_amount values found")
    if quality["age_range"] and (quality["age_range"][0] < 0 or quality["age_range"][1] > 120):
        issues.append(f"Age range suspicious: {quality['age_range']}")

    # 5. Save file locally
    os.makedirs(UPLOAD_DIR, exist_ok=True)
    ts = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
    batch_id = f"upload_{ts}"
    save_path = os.path.join(UPLOAD_DIR, f"{batch_id}.csv")
    df.to_csv(save_path, index=False)

    # 6. Insert into database
    db_rows_inserted = 0
    if db_pool:
        try:
            # Clean the data before insert
            insert_df = df[list(REQUIRED_COLUMNS)].dropna(subset=["patient_age", "billed_amount"]).copy()
            insert_df["patient_age"] = insert_df["patient_age"].astype(int)
            insert_df["billed_amount"] = insert_df["billed_amount"].astype(float)
            insert_df["chronic_count"] = insert_df["chronic_count"].fillna(0).astype(int)

            # Batch insert
            async with db_pool.acquire() as conn:
                for _, row in insert_df.iterrows():
                    try:
                        await conn.execute(
                            """INSERT INTO opd_claims
                               (patient_age, patient_gender, region, service_type,
                                facility_type, chronic_count, billed_amount, visit_date, batch_id)
                               VALUES ($1, $2, $3, $4, $5, $6, $7, CURRENT_DATE, $8)""",
                            int(row["patient_age"]),
                            str(row.get("patient_gender", "Unknown")),
                            str(row.get("region", "Unknown")),
                            str(row.get("service_type", "unknown")),
                            str(row.get("facility_type", "Unknown")),
                            int(row.get("chronic_count", 0)),
                            float(row["billed_amount"]),
                            batch_id,
                        )
                        db_rows_inserted += 1
                    except Exception as e:
                        log.warning(f"Row insert failed: {e}")

            log.info(f"Inserted {db_rows_inserted}/{len(insert_df)} rows into opd_claims")
        except Exception as e:
            log.warning(f"Database insert failed: {e}")

    # 7. Optionally retrain
    retrain_result = None
    if auto_retrain and len(df) >= 500:
        try:
            retrain_result = await _retrain_from_file(save_path, batch_id)
        except Exception as e:
            retrain_result = {"status": "failed", "error": str(e)}

    result = {
        "status": "accepted",
        "filename": file.filename,
        "batch_id": batch_id,
        "rows_parsed": len(df),
        "rows_inserted_to_db": db_rows_inserted,
        "quality": quality,
        "issues": issues,
        "file_saved": save_path,
        "description": description,
        "auto_retrain": auto_retrain,
        "retrain_result": retrain_result,
    }

    log.info(f"Dataset uploaded: {file.filename}, {len(df)} rows, {db_rows_inserted} inserted, batch={batch_id}")
    return result


async def _retrain_from_file(csv_path: str, batch_id: str) -> dict:
    """Retrain the model directly from an uploaded file (no Airflow needed)."""
    global model, model_version
    import pandas as pd
    from sklearn.ensemble import GradientBoostingRegressor
    from sklearn.model_selection import cross_val_score
    from sklearn.preprocessing import LabelEncoder

    log.info(f"Retraining from {csv_path}...")
    df = pd.read_csv(csv_path)

    # Encode categoricals
    for col in ["patient_gender", "region", "service_type", "facility_type"]:
        le = LabelEncoder()
        df[f"{col}_enc"] = le.fit_transform(df[col].fillna("Unknown").astype(str))

    df["chronic_count"] = df["chronic_count"].fillna(0).astype(int)

    # Compute target
    median_cost = df.groupby("service_type")["billed_amount"].transform("median")
    df["cost_ratio"] = np.clip(df["billed_amount"] / median_cost.replace(0, 1), 0.50, 2.50)

    features = ["patient_age", "patient_gender_enc", "region_enc", "service_type_enc",
                "chronic_count", "facility_type_enc"]
    X = df[features].values
    y = df["cost_ratio"].values

    new_model = GradientBoostingRegressor(
        n_estimators=180, max_depth=4, learning_rate=0.07,
        subsample=0.85, random_state=42,
    )
    new_model.fit(X, y)

    scores = cross_val_score(new_model, X, y, cv=min(5, len(df) // 50), scoring="neg_root_mean_squared_error")
    rmse = round(-scores.mean(), 4)
    r2 = round(new_model.score(X, y), 4)

    new_version = f"v{datetime.now(timezone.utc).strftime('%Y%m%d%H%M')}"
    new_model._opd_version = new_version

    # Backup current model
    model_path = os.getenv("MODEL_PATH", "models/opd_cost_model.pkl")
    if os.path.exists(model_path):
        backup = model_path.replace(".pkl", f"_backup.pkl")
        import shutil
        shutil.copy2(model_path, backup)

    # Save and swap
    joblib.dump(new_model, model_path)
    model = new_model
    model_version = new_version

    # Log to DB
    if db_pool:
        try:
            await db_pool.execute(
                """INSERT INTO opd_model_registry (version, accuracy_r2, rmse, status, training_rows, notes)
                   VALUES ($1, $2, $3, 'active', $4, $5)""",
                new_version, r2, rmse, len(df), f"Retrained from upload batch {batch_id}",
            )
            await db_pool.execute(
                "UPDATE opd_model_registry SET status='archived' WHERE status='active' AND version != $1",
                new_version,
            )
        except Exception as e:
            log.warning(f"Model registry update failed: {e}")

    result = {
        "status": "success",
        "new_version": new_version,
        "training_rows": len(df),
        "rmse": rmse,
        "r2": r2,
        "model_path": model_path,
    }
    log.info(f"Retrained model {new_version}: RMSE={rmse}, R²={r2}, rows={len(df)}")
    return result


@app.get("/api/v1/admin/dataset-template")
async def dataset_template():
    """Return a sample CSV template for data uploads."""
    from fastapi.responses import PlainTextResponse
    template = """patient_age,patient_gender,region,service_type,facility_type,chronic_count,billed_amount
35,Male,Phnom Penh,specialist,Private Hospital,0,65.00
28,Female,Siem Reap,consultation,Clinic,1,22.50
55,Male,Battambang,lab,Public Hospital,2,45.00
42,Female,Phnom Penh,procedure,Specialist Center,0,150.00
8,Male,Rural Areas,consultation,Public Hospital,0,18.00"""
    return PlainTextResponse(content=template, media_type="text/csv",
                             headers={"Content-Disposition": "attachment; filename=opd_claims_template.csv"})


@app.get("/api/v1/admin/upload-history")
async def upload_history():
    """List recent dataset uploads from the database."""
    if not db_pool:
        return {"status": "no_database", "uploads": []}
    try:
        rows = await db_pool.fetch("""
            SELECT batch_id, COUNT(*) as rows, MIN(ingested_at) as uploaded_at,
                   MIN(patient_age) as min_age, MAX(patient_age) as max_age,
                   ROUND(AVG(billed_amount)::numeric, 2) as avg_amount
            FROM opd_claims
            WHERE batch_id IS NOT NULL
            GROUP BY batch_id
            ORDER BY MIN(ingested_at) DESC
            LIMIT 20
        """)
        return {
            "status": "ok",
            "uploads": [
                {"batch_id": r["batch_id"], "rows": r["rows"],
                 "uploaded_at": r["uploaded_at"].isoformat() if r["uploaded_at"] else None,
                 "age_range": [r["min_age"], r["max_age"]],
                 "avg_amount": float(r["avg_amount"]) if r["avg_amount"] else None}
                for r in rows
            ]
        }
    except Exception as e:
        return {"status": "error", "detail": str(e)}


@app.get("/api/v1/admin/model-history")
async def model_history():
    """List all model versions from the registry."""
    if not db_pool:
        return {"status": "no_database", "models": []}
    try:
        rows = await db_pool.fetch("""
            SELECT version, deployed_at, accuracy_r2, rmse, status, training_rows, notes
            FROM opd_model_registry
            ORDER BY deployed_at DESC
            LIMIT 20
        """)
        return {
            "status": "ok",
            "models": [
                {"version": r["version"], "deployed_at": r["deployed_at"].isoformat() if r["deployed_at"] else None,
                 "r2": float(r["accuracy_r2"]) if r["accuracy_r2"] else None,
                 "rmse": float(r["rmse"]) if r["rmse"] else None,
                 "status": r["status"], "training_rows": r["training_rows"], "notes": r["notes"]}
                for r in rows
            ]
        }
    except Exception as e:
        return {"status": "error", "detail": str(e)}


# ─── Error Handler ───────────────────────────────────────────────────────────
@app.exception_handler(Exception)
async def global_error_handler(request: Request, exc: Exception):
    log.error(f"Unhandled error: {exc}", exc_info=True)
    return JSONResponse(status_code=500, content={"detail": "Internal server error"})
