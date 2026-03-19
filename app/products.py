"""
Country-specific insurance product definitions for Cambodia and Vietnam.
Add this file as backend/app/products.py and import in main.py

Usage in main.py:
    from app.products import COUNTRY_PRODUCTS, get_products_for_country
    
    @app.get("/api/v1/products/{country}")
    async def get_country_products(country: str):
        products = get_products_for_country(country)
        if not products:
            raise HTTPException(404, f"No products for country: {country}")
        return products
"""

COUNTRY_PRODUCTS = {
    # ═══════════════════════════════════════════════════════════════════════
    # CAMBODIA
    # ═══════════════════════════════════════════════════════════════════════
    "cambodia": {
        "country_code": "KH",
        "country_name": "Cambodia",
        "currency": "USD",
        "currency_symbol": "$",
        "market_context": {
            "healthcare_spend_per_capita": 122,
            "out_of_pocket_pct": 55,
            "uhc_score": 58,
            "private_hospital_preference_pct": 60,
            "key_cities": ["Phnom Penh", "Siem Reap", "Battambang", "Sihanoukville"],
            "notes": "Heavily privatized healthcare. Many seek treatment abroad in Thailand/Singapore for major procedures. English availability limited outside Phnom Penh.",
        },
        "regions": {
            "Phnom Penh": {"factor": 1.20, "tier": "urban"},
            "Siem Reap": {"factor": 1.05, "tier": "urban"},
            "Battambang": {"factor": 0.90, "tier": "semi_urban"},
            "Sihanoukville": {"factor": 1.10, "tier": "urban"},
            "Kampong Cham": {"factor": 0.85, "tier": "semi_urban"},
            "Rural Areas": {"factor": 0.75, "tier": "rural"},
        },
        "products": {
            # ─── OPD Products ────────────────────────────────────────────
            "opd_per_visit": {
                "id": "kh_opd_visit",
                "name": "OPD Per-Visit",
                "category": "OPD",
                "type": "per_visit",
                "description": "Pay-per-visit outpatient pricing for consultations, lab tests, and minor procedures",
                "pricing_endpoint": "/api/v1/price/visit",
                "typical_cost_range": {"min": 15, "max": 300},
                "coverage": {
                    "general_consultation": {"included": True, "typical_cost": "$25-40", "notes": "$50-60 at international hospitals like Royal Phnom Penh Hospital"},
                    "specialist_visits": {"included": True, "specialties": 12, "typical_cost": "$45-70"},
                    "lab_diagnostics": {"included": True, "tests_available": 13, "typical_cost": "$10-280"},
                    "minor_procedures": {"included": True, "procedures_available": 10, "typical_cost": "$40-300"},
                    "prescription_medication": {"included": False, "notes": "Medications typically purchased separately at pharmacies"},
                },
                "pricing_drivers": ["age", "gender", "region", "facility_type", "chronic_conditions"],
                "exclusions": ["Dental", "Optical", "Cosmetic", "Traditional/Khmer medicine"],
            },
            "opd_annual": {
                "id": "kh_opd_annual",
                "name": "OPD Annual Plan",
                "category": "OPD",
                "type": "annual_plan",
                "description": "Annual outpatient coverage with visit limits and lab/procedure allowances",
                "pricing_endpoint": "/api/v1/price/annual-plan",
                "tiers": {
                    "Essential": {"base": 180, "visits": 12, "lab_allowance": 100, "procedure_allowance": 0, "annual_limit": 1500},
                    "Plus": {"base": 380, "visits": 24, "lab_allowance": 300, "procedure_allowance": 200, "annual_limit": 4000},
                    "Premium": {"base": 650, "visits": "Unlimited", "lab_allowance": 800, "procedure_allowance": 600, "annual_limit": 10000},
                },
                "pricing_drivers": ["age", "gender", "region", "chronic_conditions", "family_size"],
                "waiting_period_days": 30,
                "exclusions": ["Pre-existing conditions (first 12 months)", "Dental", "Optical"],
            },
            "opd_packages": {
                "id": "kh_opd_packages",
                "name": "OPD Care Packages",
                "category": "OPD",
                "type": "package",
                "description": "Bundled outpatient care packages for common healthcare needs",
                "pricing_endpoint": "/api/v1/price/package",
                "packages": {
                    "health_screening": {"name": "Health Screening", "base": 120, "includes": ["CBC", "Chemistry Panel", "Lipid Panel", "Urinalysis", "ECG", "Doctor consultation"]},
                    "chronic_care": {"name": "Chronic Care (6-month)", "base": 280, "includes": ["6 consultations", "HbA1c x3", "Kidney/Liver function x2", "Medication review"]},
                    "maternity": {"name": "Maternity OPD", "base": 450, "includes": ["12 prenatal visits", "3 ultrasounds", "Lab panel x3", "Nutrition counseling"]},
                    "executive_checkup": {"name": "Executive Checkup", "base": 350, "includes": ["Full blood panel", "ECG", "Chest X-Ray", "Ultrasound", "Specialist consult x2"]},
                },
            },
            # ─── IPD Products ────────────────────────────────────────────
            "ipd_admission": {
                "id": "kh_ipd_admission",
                "name": "IPD Per-Admission",
                "category": "IPD",
                "type": "per_admission",
                "description": "Per-admission pricing for hospital stays, surgeries, and inpatient care",
                "pricing_endpoint": "/api/v1/price/ipd/admission",
                "ward_types": {
                    "General Ward": {"daily_rate": 150, "factor": 1.00},
                    "Semi-Private": {"daily_rate": 240, "factor": 1.60},
                    "Private Room": {"daily_rate": 330, "factor": 2.20},
                    "ICU": {"daily_rate": 675, "factor": 4.50},
                    "NICU": {"daily_rate": 750, "factor": 5.00},
                },
                "surgeries_available": 12,
                "typical_cost_range": {"min": 450, "max": 20000},
                "pricing_drivers": ["age", "gender", "region", "ward_type", "surgery", "length_of_stay", "comorbidities"],
                "notes": "Many Cambodians travel to Bangkok or Singapore for complex surgeries. Medical evacuation coverage recommended.",
                "exclusions": ["Cosmetic surgery", "Experimental treatments", "Self-inflicted injuries"],
            },
            "ipd_annual": {
                "id": "kh_ipd_annual",
                "name": "IPD Annual Plan",
                "category": "IPD",
                "type": "annual_plan",
                "description": "Annual inpatient insurance covering hospitalization, surgery, and ICU stays",
                "pricing_endpoint": "/api/v1/price/ipd/annual-plan",
                "tiers": {
                    "Standard": {"base": 800, "room": "General Ward", "surgery_limit": 5000, "icu_days": 3, "annual_limit": 15000},
                    "Enhanced": {"base": 1600, "room": "Semi-Private", "surgery_limit": 15000, "icu_days": 7, "annual_limit": 40000},
                    "Elite": {"base": 3200, "room": "Private Room", "surgery_limit": 50000, "icu_days": 14, "annual_limit": 100000},
                },
                "pricing_drivers": ["age", "gender", "region", "comorbidities", "family_size"],
                "waiting_period_days": 30,
                "medical_evacuation": {"included_in": ["Enhanced", "Elite"], "coverage": "Thailand/Singapore"},
            },
            "ipd_packages": {
                "id": "kh_ipd_packages",
                "name": "IPD Surgical Packages",
                "category": "IPD",
                "type": "package",
                "description": "All-inclusive surgical care packages with fixed pricing",
                "pricing_endpoint": "/api/v1/price/ipd/package",
                "packages": {
                    "maternity_delivery": {"name": "Maternity & Delivery", "base": 2800, "includes": ["Normal/C-Section", "3-night stay", "Newborn care", "Anesthesia", "Lab work"]},
                    "cardiac_care": {"name": "Cardiac Care", "base": 5500, "includes": ["Angioplasty or bypass", "5-night ICU", "Post-op monitoring", "Cardiac rehab", "Diagnostics"]},
                    "orthopedic": {"name": "Joint Replacement", "base": 7000, "includes": ["Knee/hip replacement", "Implant", "5-night stay", "Physiotherapy x10", "Follow-ups x3"]},
                    "general_surgery": {"name": "General Surgery", "base": 2000, "includes": ["Appendectomy/hernia/cholecystectomy", "2-night stay", "Anesthesia", "Post-op care", "Follow-up"]},
                },
            },
            # ─── Optional Add-ons ────────────────────────────────────────
            "dental": {
                "id": "kh_dental",
                "name": "Dental Coverage",
                "category": "Optional",
                "type": "addon",
                "description": "Basic dental coverage including cleanings, fillings, and extractions",
                "annual_limit": 500,
                "base_premium": 120,
                "covers": ["Cleanings (2/year)", "Fillings", "Extractions", "X-rays"],
                "excludes": ["Orthodontics", "Cosmetic dentistry", "Implants"],
            },
            "maternity_addon": {
                "id": "kh_maternity",
                "name": "Maternity Add-on",
                "category": "Optional",
                "type": "addon",
                "description": "Comprehensive maternity coverage from prenatal to delivery",
                "annual_limit": 5000,
                "base_premium": 350,
                "waiting_period_months": 10,
                "covers": ["Prenatal visits", "Delivery (normal/C-section)", "Postnatal care", "Newborn coverage (30 days)"],
            },
        },
    },

    # ═══════════════════════════════════════════════════════════════════════
    # VIETNAM
    # ═══════════════════════════════════════════════════════════════════════
    "vietnam": {
        "country_code": "VN",
        "country_name": "Vietnam",
        "currency": "USD",
        "currency_symbol": "$",
        "market_context": {
            "healthcare_spend_per_capita": 190,
            "out_of_pocket_pct": 40,
            "uhc_score": 68,
            "shi_coverage_pct": 93,
            "shi_contribution_rate": "4.5% of salary (3% employer, 1.5% employee)",
            "key_cities": ["Ho Chi Minh City", "Hanoi", "Da Nang", "Can Tho", "Hai Phong"],
            "notes": "Dual system: mandatory Social Health Insurance (SHI) + voluntary Private Health Insurance (PHI). SHI covers public facilities. PHI popular with expats and high-income individuals.",
        },
        "regions": {
            "Ho Chi Minh City": {"factor": 1.25, "tier": "urban"},
            "Hanoi": {"factor": 1.20, "tier": "urban"},
            "Da Nang": {"factor": 1.05, "tier": "urban"},
            "Can Tho": {"factor": 0.90, "tier": "semi_urban"},
            "Hai Phong": {"factor": 0.95, "tier": "semi_urban"},
            "Rural Areas": {"factor": 0.70, "tier": "rural"},
        },
        "products": {
            # ─── OPD Products ────────────────────────────────────────────
            "opd_per_visit": {
                "id": "vn_opd_visit",
                "name": "OPD Per-Visit",
                "category": "OPD",
                "type": "per_visit",
                "description": "Pay-per-visit outpatient pricing at private facilities (supplements SHI public coverage)",
                "pricing_endpoint": "/api/v1/price/visit",
                "typical_cost_range": {"min": 20, "max": 350},
                "coverage": {
                    "general_consultation": {"included": True, "typical_cost": "$30-50", "notes": "International clinics (FV Hospital, Vinmec) charge $50-80"},
                    "specialist_visits": {"included": True, "specialties": 12, "typical_cost": "$50-90"},
                    "lab_diagnostics": {"included": True, "tests_available": 13, "typical_cost": "$12-320"},
                    "minor_procedures": {"included": True, "procedures_available": 10, "typical_cost": "$45-350"},
                    "prescription_medication": {"included": True, "notes": "Covered within consultation at private facilities"},
                    "vaccination": {"included": True, "notes": "Available as OPD add-on, common in Vietnam PHI plans"},
                },
                "pricing_drivers": ["age", "gender", "region", "facility_type", "chronic_conditions"],
                "shi_note": "SHI covers 80% of public hospital OPD costs. This pricing is for private/supplementary coverage.",
                "exclusions": ["Traditional medicine (unless at registered facility)", "Cosmetic procedures"],
            },
            "opd_annual": {
                "id": "vn_opd_annual",
                "name": "OPD Annual Plan",
                "category": "OPD",
                "type": "annual_plan",
                "description": "Annual private outpatient coverage — supplements Vietnam's SHI for private facility access",
                "pricing_endpoint": "/api/v1/price/annual-plan",
                "tiers": {
                    "Essential": {"base": 220, "visits": 15, "lab_allowance": 150, "procedure_allowance": 0, "annual_limit": 2000, "vaccination": False},
                    "Plus": {"base": 450, "visits": 30, "lab_allowance": 400, "procedure_allowance": 250, "annual_limit": 5000, "vaccination": True},
                    "Premium": {"base": 780, "visits": "Unlimited", "lab_allowance": 1000, "procedure_allowance": 700, "annual_limit": 12000, "vaccination": True},
                },
                "co_insurance": {"rate": 0.20, "notes": "20% co-insurance on OPD; waived at panel network clinics"},
                "pricing_drivers": ["age", "gender", "region", "chronic_conditions", "family_size"],
                "waiting_period_days": 30,
                "exclusions": ["Pre-existing conditions (first 12 months)", "Dental (separate add-on)", "Optical (separate add-on)"],
            },
            "opd_packages": {
                "id": "vn_opd_packages",
                "name": "OPD Care Packages",
                "category": "OPD",
                "type": "package",
                "description": "Bundled outpatient care packages at Vietnam's private hospitals",
                "pricing_endpoint": "/api/v1/price/package",
                "packages": {
                    "health_screening": {"name": "Health Screening", "base": 140, "includes": ["CBC", "Chemistry", "Lipid", "HbA1c", "Thyroid", "Ultrasound", "ECG", "Doctor consultation"]},
                    "chronic_care": {"name": "Chronic Care (6-month)", "base": 320, "includes": ["6 specialist consultations", "HbA1c x3", "Kidney/Liver function x2", "Medication management", "Dietitian consult"]},
                    "maternity": {"name": "Maternity OPD", "base": 500, "includes": ["12 prenatal visits", "4 ultrasounds", "NIPT screening", "Lab panel x3", "Lactation counseling"]},
                    "executive_checkup": {"name": "Executive Checkup", "base": 420, "includes": ["Full blood panel", "ECG + stress test", "Chest X-Ray", "Abdominal ultrasound", "Cancer markers", "Specialist consult x2"]},
                },
            },
            # ─── IPD Products ────────────────────────────────────────────
            "ipd_admission": {
                "id": "vn_ipd_admission",
                "name": "IPD Per-Admission",
                "category": "IPD",
                "type": "per_admission",
                "description": "Per-admission pricing for private hospital stays and surgeries in Vietnam",
                "pricing_endpoint": "/api/v1/price/ipd/admission",
                "ward_types": {
                    "General Ward": {"daily_rate": 180, "factor": 1.00},
                    "Semi-Private": {"daily_rate": 290, "factor": 1.60},
                    "Private Room": {"daily_rate": 400, "factor": 2.20},
                    "ICU": {"daily_rate": 810, "factor": 4.50},
                    "NICU": {"daily_rate": 900, "factor": 5.00},
                },
                "surgeries_available": 12,
                "typical_cost_range": {"min": 540, "max": 25000},
                "pricing_drivers": ["age", "gender", "region", "ward_type", "surgery", "length_of_stay", "comorbidities"],
                "shi_note": "SHI covers 80% of public hospital IPD costs. This pricing is for private/supplementary coverage.",
                "exclusions": ["Cosmetic surgery", "Experimental treatments", "Self-inflicted injuries"],
            },
            "ipd_annual": {
                "id": "vn_ipd_annual",
                "name": "IPD Annual Plan",
                "category": "IPD",
                "type": "annual_plan",
                "description": "Annual private inpatient insurance — covers hospitalization at Vietnam's top private hospitals",
                "pricing_endpoint": "/api/v1/price/ipd/annual-plan",
                "tiers": {
                    "Standard": {"base": 950, "room": "General Ward", "surgery_limit": 6000, "icu_days": 3, "annual_limit": 18000},
                    "Enhanced": {"base": 1900, "room": "Semi-Private", "surgery_limit": 18000, "icu_days": 7, "annual_limit": 50000},
                    "Elite": {"base": 3800, "room": "Private Room", "surgery_limit": 60000, "icu_days": 14, "annual_limit": 120000},
                },
                "pricing_drivers": ["age", "gender", "region", "comorbidities", "family_size"],
                "waiting_period_days": 30,
                "medical_evacuation": {"included_in": ["Elite"], "coverage": "Singapore/Bangkok"},
            },
            "ipd_packages": {
                "id": "vn_ipd_packages",
                "name": "IPD Surgical Packages",
                "category": "IPD",
                "type": "package",
                "description": "All-inclusive surgical packages at Vietnam's leading private hospitals (FV, Vinmec, etc.)",
                "pricing_endpoint": "/api/v1/price/ipd/package",
                "packages": {
                    "maternity_delivery": {"name": "Maternity & Delivery", "base": 3200, "includes": ["Normal/C-Section", "3-night stay", "Newborn screening", "Anesthesia", "Lab work", "Lactation support"]},
                    "cardiac_care": {"name": "Cardiac Care", "base": 6500, "includes": ["Angioplasty or bypass", "5-night ICU", "Post-op monitoring", "Cardiac rehab x6", "All diagnostics"]},
                    "orthopedic": {"name": "Joint Replacement", "base": 8200, "includes": ["Knee/hip replacement", "Imported implant", "5-night stay", "Physiotherapy x12", "Follow-ups x3"]},
                    "general_surgery": {"name": "General Surgery", "base": 2400, "includes": ["Appendectomy/hernia/cholecystectomy", "2-night stay", "Anesthesia", "Post-op care", "Follow-up"]},
                },
            },
            # ─── Optional Add-ons ────────────────────────────────────────
            "dental": {
                "id": "vn_dental",
                "name": "Dental Coverage",
                "category": "Optional",
                "type": "addon",
                "description": "Dental coverage including preventive care and basic procedures",
                "annual_limit": 600,
                "base_premium": 140,
                "covers": ["Cleanings (2/year)", "Fillings", "Extractions", "X-rays", "Root canal (partial)"],
                "excludes": ["Orthodontics", "Implants", "Cosmetic whitening"],
            },
            "maternity_addon": {
                "id": "vn_maternity",
                "name": "Maternity Add-on",
                "category": "Optional",
                "type": "addon",
                "description": "Comprehensive maternity coverage at private facilities",
                "annual_limit": 6000,
                "base_premium": 420,
                "waiting_period_months": 10,
                "covers": ["Prenatal visits (unlimited)", "Delivery (normal/C-section)", "NIPT/amniocentesis", "Postnatal care", "Newborn coverage (60 days)"],
            },
            "vision": {
                "id": "vn_vision",
                "name": "Vision/Optical",
                "category": "Optional",
                "type": "addon",
                "description": "Annual vision coverage including eye exams and corrective lenses",
                "annual_limit": 300,
                "base_premium": 80,
                "covers": ["Eye exam (1/year)", "Prescription glasses/contacts", "Glaucoma screening"],
            },
        },
    },
}


def get_products_for_country(country: str) -> dict:
    """Get all products for a given country. Returns None if country not found."""
    country = country.strip().lower()
    # Support common aliases
    aliases = {"kh": "cambodia", "vn": "vietnam", "cam": "cambodia", "vie": "vietnam"}
    country = aliases.get(country, country)
    return COUNTRY_PRODUCTS.get(country)


def get_available_countries() -> list:
    """Return list of supported countries with basic info."""
    return [
        {
            "id": k,
            "name": v["country_name"],
            "code": v["country_code"],
            "currency": v["currency"],
            "regions": list(v["regions"].keys()),
            "product_count": len(v["products"]),
        }
        for k, v in COUNTRY_PRODUCTS.items()
    ]
