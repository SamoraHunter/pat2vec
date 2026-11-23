"""Test fixtures for document type classification validation."""

import random

import pandas as pd


def generate_synthetic_documents(
    n_docs: int = 200,
    seed: int = 42,
    balanced: bool = True,
) -> pd.DataFrame:
    """Generate synthetic documents across multiple medical types with ground truth labels.

    Args:
        n_docs: Number of documents to generate (ignored if balanced=True)
        seed: Random seed for reproducibility
        balanced: If True, generate equal documents per type (40 docs x 5 types = 200)

    Returns:
        DataFrame with document columns and ground_truth_type label

    """
    random.seed(seed)

    templates: dict[str, list[str]] = {
        "microbiology_report": [
            "Microbiology Report - Specimen: {specimen}\nOrganism identified: {organism}",
            "Culture results: {organism} detected. Sensitivity profile shows resistance to {antibiotic}",
            "PCR test positive for {pathogen}. No other organisms detected.",
        ],
        "mdt_note": [
            "Multidisciplinary Team Meeting Notes\nPresent: Dr X, Dr Y\nConclusion: Recommended {treatment}",
            "MDT discussion regarding {condition}. Consensus reached to proceed with {intervention}.",
        ],
        "discharge_summary": [
            "Discharge Summary\nAdmission Date: {admit_date}\nDiagnosis: {diagnosis}",
            "Patient discharged to {location}. Follow-up with {specialist} in {timeframe}.",
        ],
        "clinic_letter": [
            "Outpatient Clinic Letter\nReason for referral: {reason}\nAssessment: {assessment}\nPlan: {plan}",
            "Follow-up appointment. Patient doing well on current treatment.",
        ],
        "radiology_report": [
            "Radiology Report\nModality: {modality}\nFindings: {findings}\nImpression: {impression}",
            "Imaging study performed. No acute abnormalities noted.",
        ],
    }

    if balanced:
        n_per_type = 40
        all_docs = []
        for doc_type, type_templates in templates.items():
            docs_list = []
            random.seed(seed)
            for _ in range(n_per_type):
                template = random.choice(type_templates)

                content = template.format(
                    specimen=random.choice(["urine", "blood"]),
                    organism="E. coli",
                    antibiotic="amoxicillin",
                    pathogen="SARS-CoV-2",
                    treatment=random.choice(["surgery", "medication"]),
                    condition=random.choice(["diabetes", "hypertension"]),
                    intervention=random.choice(["monitoring", "treatment"]),
                    admit_date=f"2024-{random.randint(1, 6):02d}-01",
                    diagnosis=random.choice(["type_2_diabetes", "hypertension"]),
                    location=random.choice(["home", "rehab"]),
                    specialist=random.choice(["GP", "specialist"]),
                    timeframe="2_weeks",
                    reason=random.choice(["screening", "follow_up"]),
                    assessment=random.choice(["stable", "improving"]),
                    plan=random.choice(["continue_medication", "lifestyle_changes"]),
                    modality=random.choice(["CT", "X-ray"]),
                    findings=random.choice(["normal", "mild_abnormality"]),
                    impression=random.choice(["negative", "positive"]),
                )

                docs_list.append(
                    {
                        "document_guid": f"doc_{len(all_docs):04d}",
                        "client_idcode": f"PT{random.randint(1000, 9999)}",
                        "document_description": doc_type.replace("_", " ").title(),
                        "body_analysed": content,
                        "updatetime": f"2024-{random.randint(1, 6):02d}-15 10:00:00",
                        "document_batch_source": random.choice(["epic", "mct"]),
                        "ground_truth_type": doc_type,
                    },
                )
            all_docs.extend(docs_list)
    else:
        all_docs = []
        for idx in range(n_docs):
            doc_type = random.choice(list(templates.keys()))
            templates_list = templates[doc_type]
            template = random.choice(templates_list)

            content = template.format(
                specimen=random.choice(["urine", "blood"]),
                organism="E. coli",
                antibiotic="amoxicillin",
                pathogen="SARS-CoV-2",
                treatment=random.choice(["surgery", "medication"]),
                condition=random.choice(["diabetes", "hypertension"]),
                intervention=random.choice(["monitoring", "treatment"]),
                admit_date=f"2024-{random.randint(1, 6):02d}-01",
                diagnosis=random.choice(["type_2_diabetes", "hypertension"]),
                location=random.choice(["home", "rehab"]),
                specialist=random.choice(["GP", "specialist"]),
                timeframe="2_weeks",
                reason=random.choice(["screening", "follow_up"]),
                assessment=random.choice(["stable", "improving"]),
                plan=random.choice(["continue_medication", "lifestyle_changes"]),
                modality=random.choice(["CT", "X-ray"]),
                findings=random.choice(["normal", "mild_abnormality"]),
                impression=random.choice(["negative", "positive"]),
            )

            all_docs.append(
                {
                    "document_guid": f"doc_{idx:04d}",
                    "client_idcode": f"PT{random.randint(1000, 9999)}",
                    "document_description": doc_type.replace("_", " ").title(),
                    "body_analysed": content,
                    "updatetime": f"2024-{random.randint(1, 6):02d}-15 10:00:00",
                    "document_batch_source": random.choice(["epic", "mct"]),
                    "ground_truth_type": doc_type,
                },
            )

    return pd.DataFrame(all_docs)


def get_document_type_definitions() -> dict[str, str]:
    """Return natural language definitions for each document type."""
    return {
        "microbiology_report": (
            "Laboratory report containing microbial culture, sensitivity testing, "
            "or PCR results from clinical specimens"
        ),
        "mdt_note": (
            "Multidisciplinary team meeting discussion notes with consensus recommendations"
        ),
        "radiology_report": (
            "Imaging study results including findings and impression from radiologists"
        ),
        "discharge_summary": (
            "Hospital discharge summary with final diagnosis, medications, and follow-up instructions"
        ),
        "clinic_letter": (
            "Outpatient clinic correspondence with assessment and treatment plans"
        ),
    }


def get_document_type_text_cues() -> dict[str, list[str]]:
    """Return text cues (keywords) for each document type."""
    return {
        "microbiology_report": [
            "organism",
            "bacteria",
            "culture",
            "sensitivity",
            "sensitivities",
            "growth",
            "PCR",
            "specimen",
            "microbiologist",
        ],
        "mdt_note": [
            "MDT",
            "multidisciplinary",
            "team meeting",
            "consensus",
            "recommendation",
            "discussion",
            "present:",
            "dr ",
        ],
        "radiology_report": [
            "CT",
            "MRI",
            "X-ray",
            "Findings",
            "Impression",
            "Radiologist",
            "imaging",
            "modality",
            "abnormality",
        ],
        "discharge_summary": [
            "Discharge",
            "Admission",
            "Diagnosis",
            "Medications",
            "discharged to",
            "follow-up",
            "summary",
        ],
        "clinic_letter": [
            "Outpatient",
            "Clinic Letter",
            "Assessment",
            "Plan",
            "Referral",
            "Follow-up",
            "appointment",
        ],
    }
