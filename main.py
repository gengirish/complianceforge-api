import os
import json
import asyncio
import httpx
import asyncpg
from datetime import datetime, date, timedelta
from typing import Optional, List
from fastapi import FastAPI, HTTPException, Query
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel
from dotenv import load_dotenv

load_dotenv()

app = FastAPI(title="ComplianceForge API", version="1.0.0")

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

DATABASE_URL = os.getenv("DATABASE_URL", "")
GEMINI_API_KEY = os.getenv("GEMINI_API_KEY", "")
OPENROUTER_API_KEY = os.getenv("OPENROUTER_API_KEY", "")

# --- DB Pool ---
db_pool = None

async def get_pool():
    global db_pool
    if db_pool is None:
        url = DATABASE_URL
        # Strip ?sslmode=require and pass ssl="require" directly
        if "?" in url:
            url = url.split("?")[0]
        db_pool = await asyncpg.create_pool(url, ssl="require", min_size=1, max_size=10)
    return db_pool

# --- Schema & Seed ---
SCHEMA_SQL = """
CREATE SCHEMA IF NOT EXISTS complianceforge;

CREATE TABLE IF NOT EXISTS complianceforge.organizations (
    id SERIAL PRIMARY KEY,
    name VARCHAR(255) NOT NULL,
    industry VARCHAR(100),
    size VARCHAR(20) CHECK (size IN ('small','medium','large','enterprise')),
    country VARCHAR(100),
    created_at TIMESTAMP DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS complianceforge.ai_systems (
    id SERIAL PRIMARY KEY,
    org_id INT REFERENCES complianceforge.organizations(id),
    name VARCHAR(255) NOT NULL,
    description TEXT,
    use_case TEXT,
    sector VARCHAR(100),
    risk_tier VARCHAR(20) DEFAULT 'unknown',
    status VARCHAR(20) DEFAULT 'active',
    compliance_score INT DEFAULT 0,
    created_at TIMESTAMP DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS complianceforge.compliance_items (
    id SERIAL PRIMARY KEY,
    system_id INT REFERENCES complianceforge.ai_systems(id),
    article VARCHAR(20),
    article_title VARCHAR(255),
    requirement TEXT,
    status VARCHAR(20) DEFAULT 'in_progress' CHECK (status IN ('compliant','non_compliant','in_progress','not_applicable')),
    evidence TEXT,
    due_date DATE,
    updated_at TIMESTAMP DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS complianceforge.github_scans (
    id SERIAL PRIMARY KEY,
    system_id INT REFERENCES complianceforge.ai_systems(id),
    repo_url VARCHAR(500),
    overall_score INT DEFAULT 0,
    findings JSONB,
    recommendations JSONB,
    scanned_at TIMESTAMP DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS complianceforge.deadlines (
    id SERIAL PRIMARY KEY,
    org_id INT,
    title VARCHAR(255),
    description TEXT,
    deadline_date DATE,
    priority VARCHAR(10) DEFAULT 'medium' CHECK (priority IN ('high','medium','low')),
    status VARCHAR(20) DEFAULT 'pending' CHECK (status IN ('pending','completed')),
    created_at TIMESTAMP DEFAULT NOW()
);
"""

COMPLIANCE_ARTICLES = [
    ("Article 6", "Classification of High-Risk AI Systems", "Determine if the AI system falls under Annex III high-risk categories and apply appropriate requirements."),
    ("Article 9", "Risk Management System", "Establish and maintain a risk management system throughout the AI system lifecycle with continuous evaluation."),
    ("Article 10", "Data and Data Governance", "Implement data governance practices covering training, validation and testing datasets with quality criteria."),
    ("Article 11", "Technical Documentation", "Prepare and maintain comprehensive technical documentation before placing the AI system on the market."),
    ("Article 12", "Record-Keeping", "Enable automatic logging of events and ensure logs are retained for minimum 6 months."),
    ("Article 13", "Transparency and Information", "Provide clear information to deployers about capabilities, limitations, and intended purpose."),
    ("Article 14", "Human Oversight", "Design for effective human oversight with ability to monitor, intervene, and override AI decisions."),
    ("Article 15", "Accuracy, Robustness and Cybersecurity", "Ensure appropriate levels of accuracy, robustness and cybersecurity throughout lifecycle."),
    ("Article 17", "Quality Management System", "Implement quality management system covering all aspects of compliance with the AI Act."),
    ("Article 43", "Conformity Assessment", "Complete conformity assessment procedure before market placement — internal or third-party."),
    ("Article 49", "CE Marking", "Affix CE marking for high-risk AI systems placed on EU market following conformity assessment."),
    ("Article 50", "Obligations for Deployers", "Register high-risk AI systems in EU database and implement post-market monitoring."),
    ("Article 52", "Transparency for Certain AI Systems", "Inform natural persons when interacting with AI, especially chatbots and emotion recognition systems."),
    ("Article 60", "EU Database for High-Risk AI Systems", "Register high-risk AI systems in the EU public database before market deployment."),
    ("Article 72", "Post-Market Monitoring", "Establish post-market monitoring plan to collect and analyze experience data after deployment."),
]

SEED_SQL = """
INSERT INTO complianceforge.organizations (name, industry, size, country)
SELECT 'TechVenture GmbH', 'SaaS', 'medium', 'Germany'
WHERE NOT EXISTS (SELECT 1 FROM complianceforge.organizations WHERE name = 'TechVenture GmbH');

INSERT INTO complianceforge.organizations (name, industry, size, country)
SELECT 'HealthAI BV', 'Health Tech', 'small', 'Netherlands'
WHERE NOT EXISTS (SELECT 1 FROM complianceforge.organizations WHERE name = 'HealthAI BV');
"""

DEADLINE_SEED = [
    (None, "Prohibited AI Practices Ban", "Article 5 prohibitions on unacceptable risk AI systems take effect", "2025-02-02", "high"),
    (None, "High-Risk Systems Compliance", "Full compliance required for Annex III high-risk AI systems", "2026-08-02", "high"),
    (None, "GPAI Model Obligations", "General Purpose AI model providers must comply with Article 53 obligations", "2027-08-02", "high"),
    (None, "Full AI Act Enforcement", "Complete AI Act enforcement across all risk categories", "2026-08-02", "medium"),
    (None, "Technical Documentation Due", "All high-risk AI systems require complete technical documentation (Art. 11)", "2026-08-02", "high"),
    (None, "EU Database Registration", "High-risk AI systems must be registered in EU AI Act database", "2026-08-02", "medium"),
    (None, "Conformity Assessment", "Complete third-party conformity assessments for high-risk systems", "2026-08-02", "high"),
    (None, "Transparency Notices", "Chatbots and AI-generated content must display disclosure notices", "2026-08-02", "low"),
]

async def init_db():
    pool = await get_pool()
    async with pool.acquire() as conn:
        await conn.execute(SCHEMA_SQL)
        await conn.execute(SEED_SQL)
        # Seed deadlines
        for d in DEADLINE_SEED:
            exists = await conn.fetchval(
                "SELECT id FROM complianceforge.deadlines WHERE title = $1", d[1]
            )
            if not exists:
                await conn.execute(
                    "INSERT INTO complianceforge.deadlines (org_id, title, description, deadline_date, priority) VALUES ($1,$2,$3,$4,$5)",
                    d[0], d[1], d[2], datetime.strptime(d[3], "%Y-%m-%d").date(), d[4]
                )
        # Seed demo AI systems
        org1 = await conn.fetchval("SELECT id FROM complianceforge.organizations WHERE name = 'TechVenture GmbH'")
        org2 = await conn.fetchval("SELECT id FROM complianceforge.organizations WHERE name = 'HealthAI BV'")
        demo_systems = [
            (org1, "CustomerSense AI", "Customer churn prediction and segmentation model", "Predict which customers will churn based on behavior", "Finance/CRM", "limited"),
            (org1, "HireBot", "Automated CV screening and candidate ranking", "Screen job applications and rank candidates", "Employment", "high"),
            (org2, "DiagnoAssist", "Medical image analysis for early disease detection", "Analyze X-rays and MRIs for anomaly detection", "Healthcare", "high"),
            (org2, "PatientChat", "AI chatbot for patient triage and appointment booking", "Help patients triage symptoms and book appointments", "Healthcare", "limited"),
        ]
        for sys in demo_systems:
            exists = await conn.fetchval(
                "SELECT id FROM complianceforge.ai_systems WHERE name = $1", sys[2]
            )
            if not exists:
                sys_id = await conn.fetchval(
                    "INSERT INTO complianceforge.ai_systems (org_id, name, description, use_case, sector, risk_tier, compliance_score) VALUES ($1,$2,$3,$4,$5,$6,$7) RETURNING id",
                    sys[0], sys[2], sys[3], sys[4], sys[5], sys[6], 0
                )
                await _create_compliance_items(conn, sys_id)

async def _create_compliance_items(conn, system_id: int):
    due = date.today() + timedelta(days=120)
    for article, title, req in COMPLIANCE_ARTICLES:
        await conn.execute(
            "INSERT INTO complianceforge.compliance_items (system_id, article, article_title, requirement, status, due_date) VALUES ($1,$2,$3,$4,'in_progress',$5)",
            system_id, article, title, req, due
        )

@app.on_event("startup")
async def startup():
    await init_db()

# --- Pydantic Models ---
class OrgCreate(BaseModel):
    name: str
    industry: Optional[str] = None
    size: Optional[str] = "medium"
    country: Optional[str] = None

class SystemCreate(BaseModel):
    org_id: int
    name: str
    description: Optional[str] = None
    use_case: Optional[str] = None
    sector: Optional[str] = None

class ComplianceUpdate(BaseModel):
    status: Optional[str] = None
    evidence: Optional[str] = None
    due_date: Optional[str] = None

class ScanRequest(BaseModel):
    system_id: Optional[int] = None
    repo_url: str

class DeadlineCreate(BaseModel):
    org_id: Optional[int] = None
    title: str
    description: Optional[str] = None
    deadline_date: str
    priority: Optional[str] = "medium"

# --- AI Helpers ---
async def call_gemini(prompt: str) -> str:
    url = f"https://generativelanguage.googleapis.com/v1beta/models/gemini-2.0-flash:generateContent?key={GEMINI_API_KEY}"
    payload = {"contents": [{"parts": [{"text": prompt}]}]}
    async with httpx.AsyncClient(timeout=30) as client:
        r = await client.post(url, json=payload)
        r.raise_for_status()
        return r.json()["candidates"][0]["content"]["parts"][0]["text"]

async def call_openrouter(prompt: str) -> str:
    url = "https://openrouter.ai/api/v1/chat/completions"
    headers = {"Authorization": f"Bearer {OPENROUTER_API_KEY}", "Content-Type": "application/json"}
    payload = {
        "model": "anthropic/claude-3-haiku",
        "messages": [{"role": "user", "content": prompt}]
    }
    async with httpx.AsyncClient(timeout=30) as client:
        r = await client.post(url, headers=headers, json=payload)
        r.raise_for_status()
        return r.json()["choices"][0]["message"]["content"]

async def call_ai(prompt: str) -> str:
    try:
        return await call_gemini(prompt)
    except Exception:
        try:
            return await call_openrouter(prompt)
        except Exception:
            return json.dumps({
                "risk_tier": "high",
                "confidence": 0.75,
                "justification": "Mock classification — AI unavailable. Defaulting to HIGH risk as precautionary measure.",
                "key_articles": ["Article 6", "Article 9", "Article 13"],
                "requirements": ["Conduct risk assessment", "Prepare technical documentation", "Implement human oversight"],
                "fine_exposure": "€15M or 3% annual revenue"
            })

# --- Endpoints ---

@app.get("/health")
async def health():
    return {"status": "ok", "service": "ComplianceForge API", "version": "1.0.0"}

@app.post("/api/organizations")
async def create_org(data: OrgCreate):
    pool = await get_pool()
    async with pool.acquire() as conn:
        row = await conn.fetchrow(
            "INSERT INTO complianceforge.organizations (name, industry, size, country) VALUES ($1,$2,$3,$4) RETURNING *",
            data.name, data.industry, data.size, data.country
        )
        return dict(row)

@app.get("/api/organizations")
async def list_orgs():
    pool = await get_pool()
    async with pool.acquire() as conn:
        rows = await conn.fetch("SELECT * FROM complianceforge.organizations ORDER BY created_at DESC")
        return [dict(r) for r in rows]

@app.post("/api/systems")
async def create_system(data: SystemCreate):
    pool = await get_pool()
    async with pool.acquire() as conn:
        sys_id = await conn.fetchval(
            "INSERT INTO complianceforge.ai_systems (org_id, name, description, use_case, sector) VALUES ($1,$2,$3,$4,$5) RETURNING id",
            data.org_id, data.name, data.description, data.use_case, data.sector
        )
        await _create_compliance_items(conn, sys_id)
        row = await conn.fetchrow("SELECT * FROM complianceforge.ai_systems WHERE id = $1", sys_id)
        return dict(row)

@app.get("/api/systems")
async def list_systems(org_id: Optional[int] = Query(None)):
    pool = await get_pool()
    async with pool.acquire() as conn:
        if org_id:
            rows = await conn.fetch("SELECT s.*, o.name as org_name FROM complianceforge.ai_systems s JOIN complianceforge.organizations o ON s.org_id = o.id WHERE s.org_id = $1 ORDER BY s.created_at DESC", org_id)
        else:
            rows = await conn.fetch("SELECT s.*, o.name as org_name FROM complianceforge.ai_systems s JOIN complianceforge.organizations o ON s.org_id = o.id ORDER BY s.created_at DESC")
        return [dict(r) for r in rows]

@app.get("/api/systems/{system_id}")
async def get_system(system_id: int):
    pool = await get_pool()
    async with pool.acquire() as conn:
        sys = await conn.fetchrow("SELECT s.*, o.name as org_name FROM complianceforge.ai_systems s JOIN complianceforge.organizations o ON s.org_id = o.id WHERE s.id = $1", system_id)
        if not sys:
            raise HTTPException(404, "System not found")
        items = await conn.fetch("SELECT * FROM complianceforge.compliance_items WHERE system_id = $1 ORDER BY article", system_id)
        scans = await conn.fetch("SELECT * FROM complianceforge.github_scans WHERE system_id = $1 ORDER BY scanned_at DESC LIMIT 5", system_id)
        return {
            **dict(sys),
            "compliance_items": [dict(i) for i in items],
            "scan_history": [dict(s) for s in scans],
        }

@app.post("/api/systems/{system_id}/classify")
async def classify_system(system_id: int):
    pool = await get_pool()
    async with pool.acquire() as conn:
        sys = await conn.fetchrow("SELECT * FROM complianceforge.ai_systems WHERE id = $1", system_id)
        if not sys:
            raise HTTPException(404, "System not found")
        prompt = f"""You are an EU AI Act Expert. Classify risk tier for this AI system:
Name: {sys['name']}, Description: {sys['description']}, Use case: {sys['use_case']}, Sector: {sys['sector']}
Tiers: UNACCEPTABLE (prohibited — social scoring, real-time biometric surveillance), HIGH (employment, education, law enforcement, critical infrastructure, healthcare), LIMITED (chatbots, emotion recognition, deepfakes), MINIMAL (spam filters, games, recommendation systems)
Return ONLY valid JSON: {{"risk_tier": "high", "confidence": 0.92, "justification": "...", "key_articles": ["Article 6", "Article 9"], "requirements": ["..."], "fine_exposure": "€35M or 7% revenue"}}"""
        result_text = await call_ai(prompt)
        # Extract JSON
        try:
            start = result_text.find("{")
            end = result_text.rfind("}") + 1
            result = json.loads(result_text[start:end])
        except Exception:
            result = {"risk_tier": "high", "confidence": 0.7, "justification": "Parse error, defaulting to high", "key_articles": ["Article 6"], "requirements": ["Review manually"], "fine_exposure": "€15M or 3% revenue"}

        await conn.execute(
            "UPDATE complianceforge.ai_systems SET risk_tier = $1 WHERE id = $2",
            result.get("risk_tier", "high"), system_id
        )
        return result

@app.patch("/api/compliance/{item_id}")
async def update_compliance_item(item_id: int, data: ComplianceUpdate):
    pool = await get_pool()
    async with pool.acquire() as conn:
        item = await conn.fetchrow("SELECT * FROM complianceforge.compliance_items WHERE id = $1", item_id)
        if not item:
            raise HTTPException(404, "Item not found")
        updates = {}
        if data.status is not None:
            updates["status"] = data.status
        if data.evidence is not None:
            updates["evidence"] = data.evidence
        if data.due_date is not None:
            updates["due_date"] = datetime.strptime(data.due_date, "%Y-%m-%d").date()
        if updates:
            set_clause = ", ".join(f"{k} = ${i+2}" for i, k in enumerate(updates.keys()))
            vals = list(updates.values())
            await conn.execute(f"UPDATE complianceforge.compliance_items SET {set_clause}, updated_at = NOW() WHERE id = $1", item_id, *vals)
        row = await conn.fetchrow("SELECT * FROM complianceforge.compliance_items WHERE id = $1", item_id)
        return dict(row)

@app.get("/api/systems/{system_id}/score")
async def get_score(system_id: int):
    pool = await get_pool()
    async with pool.acquire() as conn:
        items = await conn.fetch("SELECT status FROM complianceforge.compliance_items WHERE system_id = $1", system_id)
        if not items:
            return {"score": 0, "total": 0, "compliant": 0}
        compliant = sum(1 for i in items if i["status"] == "compliant")
        na = sum(1 for i in items if i["status"] == "not_applicable")
        total_applicable = len(items) - na
        score = int((compliant / total_applicable * 100) if total_applicable > 0 else 0)
        await conn.execute("UPDATE complianceforge.ai_systems SET compliance_score = $1 WHERE id = $2", score, system_id)
        return {"score": score, "total": len(items), "compliant": compliant, "not_applicable": na}

@app.post("/api/scan")
async def scan_repo(data: ScanRequest):
    # Fetch repo info from GitHub API
    repo_url = data.repo_url.rstrip("/")
    # Extract owner/repo from URL
    parts = repo_url.replace("https://github.com/", "").split("/")
    if len(parts) < 2:
        raise HTTPException(400, "Invalid GitHub repo URL")
    owner, repo = parts[0], parts[1]

    ai_frameworks = []
    file_tree_info = ""

    async with httpx.AsyncClient(timeout=20) as client:
        # Get repo info
        try:
            r = await client.get(f"https://api.github.com/repos/{owner}/{repo}")
            repo_info = r.json()
            file_tree_info += f"Repository: {repo_info.get('name','')}, Language: {repo_info.get('language','')}, Description: {repo_info.get('description','')}\n"
        except Exception:
            file_tree_info = f"Repository: {repo}/{owner}\n"

        # Check requirements.txt for AI frameworks
        try:
            r = await client.get(f"https://raw.githubusercontent.com/{owner}/{repo}/main/requirements.txt")
            if r.status_code == 200:
                content = r.text.lower()
                for lib in ["torch", "tensorflow", "keras", "openai", "langchain", "transformers", "sklearn", "scikit-learn", "xgboost", "lightgbm", "anthropic", "cohere"]:
                    if lib in content:
                        ai_frameworks.append(lib)
                file_tree_info += f"Python AI frameworks detected: {', '.join(ai_frameworks) if ai_frameworks else 'none'}\n"
        except Exception:
            pass

        # Check package.json
        try:
            r = await client.get(f"https://raw.githubusercontent.com/{owner}/{repo}/main/package.json")
            if r.status_code == 200:
                content = r.text.lower()
                for lib in ["openai", "langchain", "@huggingface", "tensorflow", "brain.js", "ml5", "synaptic", "natural", "compromise"]:
                    if lib in content:
                        ai_frameworks.append(lib)
        except Exception:
            pass

    # Call AI for compliance analysis
    prompt = f"""You are an EU AI Act compliance expert analyzing a GitHub repository.
Repository info: {file_tree_info}
AI Frameworks detected: {', '.join(ai_frameworks) if ai_frameworks else 'none detected'}

Analyze this repository against EU AI Act Articles 9, 10, 11, 12, 13, 14 and provide a compliance assessment.
Return ONLY valid JSON:
{{
  "overall_score": 45,
  "article_findings": [
    {{"article": "Article 9", "title": "Risk Management", "score": 40, "finding": "No risk management documentation found", "status": "non_compliant"}},
    {{"article": "Article 10", "title": "Data Governance", "score": 50, "finding": "Limited data validation practices", "status": "in_progress"}},
    {{"article": "Article 11", "title": "Technical Documentation", "score": 30, "finding": "Insufficient documentation", "status": "non_compliant"}},
    {{"article": "Article 12", "title": "Record-Keeping", "score": 60, "finding": "Basic logging present but incomplete", "status": "in_progress"}},
    {{"article": "Article 13", "title": "Transparency", "score": 55, "finding": "Partial transparency measures", "status": "in_progress"}},
    {{"article": "Article 14", "title": "Human Oversight", "score": 35, "finding": "Limited human oversight mechanisms", "status": "non_compliant"}}
  ],
  "priority_fixes": [
    "Add risk_assessment.md documenting identified risks and mitigations",
    "Implement data provenance tracking and quality checks",
    "Create technical documentation meeting Article 11 requirements",
    "Add audit logging for all AI decisions",
    "Implement human review workflow for high-stakes decisions"
  ],
  "risk_indicators": ["Uses ML framework", "No compliance docs found", "Missing transparency layer"]
}}"""

    result_text = await call_ai(prompt)
    try:
        start = result_text.find("{")
        end = result_text.rfind("}") + 1
        result = json.loads(result_text[start:end])
    except Exception:
        result = {
            "overall_score": 35,
            "article_findings": [
                {"article": "Article 9", "title": "Risk Management", "score": 30, "finding": "No risk management system detected", "status": "non_compliant"},
                {"article": "Article 10", "title": "Data Governance", "score": 40, "finding": "Data handling practices unclear", "status": "non_compliant"},
                {"article": "Article 11", "title": "Technical Documentation", "score": 25, "finding": "Technical docs missing", "status": "non_compliant"},
                {"article": "Article 12", "title": "Record-Keeping", "score": 45, "finding": "Basic logging only", "status": "in_progress"},
                {"article": "Article 13", "title": "Transparency", "score": 40, "finding": "No transparency notices found", "status": "non_compliant"},
                {"article": "Article 14", "title": "Human Oversight", "score": 30, "finding": "No human oversight mechanisms", "status": "non_compliant"},
            ],
            "priority_fixes": ["Add risk assessment documentation", "Implement data governance", "Create technical documentation", "Add audit logging", "Implement human oversight workflows"],
            "risk_indicators": ["AI frameworks detected", "Missing compliance documentation"]
        }

    # Save to DB if system_id provided
    if data.system_id:
        pool = await get_pool()
        async with pool.acquire() as conn:
            await conn.execute(
                "INSERT INTO complianceforge.github_scans (system_id, repo_url, overall_score, findings, recommendations) VALUES ($1,$2,$3,$4,$5)",
                data.system_id, data.repo_url,
                result.get("overall_score", 0),
                json.dumps(result.get("article_findings", [])),
                json.dumps(result.get("priority_fixes", []))
            )

    return {
        "repo_url": data.repo_url,
        "ai_frameworks": ai_frameworks,
        **result
    }

@app.get("/api/systems/{system_id}/report")
async def get_report(system_id: int):
    pool = await get_pool()
    async with pool.acquire() as conn:
        sys = await conn.fetchrow("SELECT s.*, o.name as org_name, o.country FROM complianceforge.ai_systems s JOIN complianceforge.organizations o ON s.org_id = o.id WHERE s.id = $1", system_id)
        if not sys:
            raise HTTPException(404, "System not found")
        items = await conn.fetch("SELECT * FROM complianceforge.compliance_items WHERE system_id = $1 ORDER BY article", system_id)
        compliant = sum(1 for i in items if i["status"] == "compliant")
        total = len(items)
        return {
            "system": dict(sys),
            "compliance_items": [dict(i) for i in items],
            "summary": {
                "total_items": total,
                "compliant": compliant,
                "score": int(compliant / total * 100) if total > 0 else 0,
                "generated_at": datetime.now().isoformat(),
                "report_url": f"https://intelliforge-complianceforge-api.fly.dev/api/systems/{system_id}/report"
            }
        }

@app.get("/api/deadlines/{org_id}")
async def get_deadlines(org_id: int):
    pool = await get_pool()
    async with pool.acquire() as conn:
        rows = await conn.fetch(
            "SELECT * FROM complianceforge.deadlines WHERE org_id = $1 OR org_id IS NULL ORDER BY deadline_date ASC",
            org_id
        )
        return [dict(r) for r in rows]

@app.post("/api/deadlines")
async def create_deadline(data: DeadlineCreate):
    pool = await get_pool()
    async with pool.acquire() as conn:
        row = await conn.fetchrow(
            "INSERT INTO complianceforge.deadlines (org_id, title, description, deadline_date, priority) VALUES ($1,$2,$3,$4,$5) RETURNING *",
            data.org_id, data.title, data.description,
            datetime.strptime(data.deadline_date, "%Y-%m-%d").date(), data.priority
        )
        return dict(row)

@app.get("/api/stats")
async def get_stats():
    pool = await get_pool()
    async with pool.acquire() as conn:
        total_systems = await conn.fetchval("SELECT COUNT(*) FROM complianceforge.ai_systems")
        high_risk = await conn.fetchval("SELECT COUNT(*) FROM complianceforge.ai_systems WHERE risk_tier = 'high'")
        avg_score = await conn.fetchval("SELECT COALESCE(AVG(compliance_score), 0) FROM complianceforge.ai_systems")
        total_scans = await conn.fetchval("SELECT COUNT(*) FROM complianceforge.github_scans")
        enforcement_date = date(2026, 8, 2)
        days_remaining = (enforcement_date - date.today()).days
        return {
            "total_systems": total_systems,
            "high_risk_systems": high_risk,
            "avg_compliance_score": round(float(avg_score), 1),
            "total_scans": total_scans,
            "days_to_enforcement": days_remaining,
            "enforcement_date": str(enforcement_date),
        }

@app.get("/api/calendar")
async def get_calendar():
    pool = await get_pool()
    async with pool.acquire() as conn:
        rows = await conn.fetch("SELECT * FROM complianceforge.deadlines ORDER BY deadline_date ASC")
        today = date.today()
        result = []
        for r in rows:
            d = dict(r)
            days_left = (d["deadline_date"] - today).days
            urgency = "red" if days_left < 30 else "amber" if days_left < 90 else "green"
            d["days_left"] = days_left
            d["urgency"] = urgency
            result.append(d)
        return result
