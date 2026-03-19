-- ─── OPD Pricing Platform — Database Setup (Supabase SQL Editor) ────────────
-- Run once in: Supabase Dashboard → SQL Editor → New Query → Run

-- 1. Quote Log
CREATE TABLE IF NOT EXISTS opd_quote_log (
    id              SERIAL PRIMARY KEY,
    quote_ref       VARCHAR(30) UNIQUE NOT NULL,
    request_type    VARCHAR(20) NOT NULL,  -- visit | annual_plan | package
    created_at      TIMESTAMP DEFAULT NOW(),
    input_json      JSONB NOT NULL,
    total_cost      DECIMAL(10,2) NOT NULL,
    breakdown_json  JSONB,
    model_version   VARCHAR(30) NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_opd_quote_created ON opd_quote_log (created_at DESC);
CREATE INDEX IF NOT EXISTS idx_opd_quote_type ON opd_quote_log (request_type);

-- 2. Service Rate Cards
CREATE TABLE IF NOT EXISTS opd_service_rates (
    id              SERIAL PRIMARY KEY,
    service_type    VARCHAR(30) NOT NULL,
    service_name    VARCHAR(100) NOT NULL,
    base_cost       DECIMAL(10,2) NOT NULL,
    effective_date  DATE DEFAULT CURRENT_DATE,
    expiry_date     DATE,
    CONSTRAINT opd_rates_unique UNIQUE (service_type, service_name, effective_date)
);

-- 3. Claims / Utilization Data (for retraining)
CREATE TABLE IF NOT EXISTS opd_claims (
    id              SERIAL PRIMARY KEY,
    patient_age     INT NOT NULL,
    patient_gender  VARCHAR(10),
    region          VARCHAR(30),
    service_type    VARCHAR(30),
    facility_type   VARCHAR(30),
    chronic_count   INT DEFAULT 0,
    billed_amount   DECIMAL(10,2) NOT NULL,
    paid_amount     DECIMAL(10,2),
    visit_date      DATE NOT NULL,
    ingested_at     TIMESTAMP DEFAULT NOW(),
    batch_id        VARCHAR(50)
);
CREATE INDEX IF NOT EXISTS idx_opd_claims_date ON opd_claims (visit_date DESC);

-- 4. Model Registry
CREATE TABLE IF NOT EXISTS opd_model_registry (
    id              SERIAL PRIMARY KEY,
    version         VARCHAR(30) UNIQUE NOT NULL,
    deployed_at     TIMESTAMP DEFAULT NOW(),
    accuracy_r2     DECIMAL(5,4),
    rmse            DECIMAL(8,4),
    status          VARCHAR(20) DEFAULT 'staged',
    training_rows   INT,
    notes           TEXT
);

-- 5. Airflow Run Log
CREATE TABLE IF NOT EXISTS opd_airflow_runs (
    id              SERIAL PRIMARY KEY,
    dag_id          VARCHAR(50) NOT NULL,
    run_id          VARCHAR(100),
    state           VARCHAR(20),
    started_at      TIMESTAMP,
    finished_at     TIMESTAMP,
    metrics_json    JSONB
);

-- ─── Seed Service Rates ─────────────────────────────────────────────────────
INSERT INTO opd_service_rates (service_type, service_name, base_cost) VALUES
    ('consultation', 'General Practice', 25.00),
    ('consultation', 'Internal Medicine', 40.00),
    ('specialist', 'Cardiology', 65.00),
    ('specialist', 'Orthopedics', 60.00),
    ('specialist', 'Dermatology', 45.00),
    ('specialist', 'ENT', 50.00),
    ('specialist', 'Ophthalmology', 55.00),
    ('specialist', 'Neurology', 70.00),
    ('specialist', 'Pediatrics', 35.00),
    ('specialist', 'Gynecology', 50.00),
    ('specialist', 'Urology', 55.00),
    ('specialist', 'Gastroenterology', 60.00),
    ('lab', 'Complete Blood Count', 15.00),
    ('lab', 'Blood Chemistry Panel', 25.00),
    ('lab', 'Urinalysis', 10.00),
    ('lab', 'Lipid Panel', 20.00),
    ('lab', 'Thyroid Function', 30.00),
    ('lab', 'HbA1c', 18.00),
    ('lab', 'Liver Function', 22.00),
    ('lab', 'Kidney Function', 22.00),
    ('lab', 'X-Ray', 35.00),
    ('lab', 'Ultrasound', 50.00),
    ('lab', 'ECG', 25.00),
    ('lab', 'CT Scan', 150.00),
    ('lab', 'MRI', 280.00),
    ('procedure', 'Wound Care', 40.00),
    ('procedure', 'Minor Excision', 120.00),
    ('procedure', 'Joint Injection', 80.00),
    ('procedure', 'Abscess Drainage', 90.00),
    ('procedure', 'Endoscopy', 250.00),
    ('procedure', 'Colonoscopy', 300.00),
    ('procedure', 'Biopsy', 180.00),
    ('procedure', 'Cast Application', 70.00),
    ('procedure', 'Fracture Reduction', 200.00),
    ('procedure', 'Foreign Body Removal', 60.00)
ON CONFLICT DO NOTHING;

SELECT service_type, COUNT(*) as services, MIN(base_cost) as min_cost, MAX(base_cost) as max_cost
FROM opd_service_rates GROUP BY service_type ORDER BY service_type;
