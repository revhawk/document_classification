import yaml
from typing import Dict, Any
from langchain_core.runnables import RunnableLambda, RunnablePassthrough
from langchain_community.chat_models import ChatOpenAI
from langchain_typesafe import TypeSafeClassifier, Choice, Noul


def load_catalog(catalog_path: str = "routing.catalog.yaml") -> Dict[str, Any]:
    with open(catalog_path, "r", encoding="utf-8") as f:
        return yaml.safe_load(f)


def build_remediation_chain(catalog_path: str = "routing.catalog.yaml"):
    catalog = load_catalog(catalog_path)
    categories = catalog["categories"]
    
    # Construct Jev Choice options from external YAML catalog
    folder_choices = [
        Choice(key=cat_key, description=cat_val["description"])
        for cat_key, cat_val in categories.items()
    ]
    
    # Define multi-attribute Jev classifier schema
    classifier = TypeSafeClassifier(
        folder=Choice(choices=folder_choices),
        is_readable_document=Noul(
            description="Evaluates whether the snippet contains coherent readable document text vs garbage/scanned noise.",
            bounds=(0.0, 1.0)
        )
    )
    
    # Base LLM instantiation (Compatible with OpenAI / Azure / Local vLLM)
    base_llm = ChatOpenAI(model="gpt-4o-mini", temperature=0.0)
    jev_chain = classifier.to_runnable(base_llm)

    def prepare_llm_input(inputs: dict) -> str:
        return (
            f"Document Title: {inputs.get('title', 'N/A')}\n"
            f"Page 1 Top Heading: {inputs.get('top_heading', 'N/A')}\n"
            f"Extracted Content Snippet:\n{inputs.get('text_snippet', '')}"
        )

    def post_process_classification(results: dict, config: dict) -> dict:
        doc_meta = config["input_doc"]
        
        # Zero-Cost Guardrail Enforcement
        if doc_meta["is_corrupt_or_empty"]:
            return {
                "file_name": doc_meta["file_name"],
                "file_path": doc_meta["file_path"],
                "assigned_category": "UNREADABLE",
                "confidence_score": 0.0000,
                "action_code": "UNREADABLE_SOURCE",
                "target_path": "N/A - MANUAL REPAIR REQUIRED",
                "reasoning": "Zero-cost guardrail triggered: File corrupted or extracted text < 20 chars."
            }
            
        classification = results["classification"]
        selected_key = classification.folder.value
        confidence = round(float(classification.folder.confidence), 4)
        is_readable = float(classification.is_readable_document.value)
        
        # Determine Action Code based on calibrated thresholds
        if is_readable < 0.40:
            action_code = "UNREADABLE_SOURCE"
            target_path = "N/A - UNREADABLE CONTENT"
        elif confidence >= catalog["settings"]["default_confidence_threshold"]:
            action_code = "AUTO_APPLY"
            target_path = categories[selected_key]["target_path"]
        elif confidence >= catalog["settings"]["min_ambiguous_threshold"]:
            action_code = "REVIEW_AMBIGUOUS"
            target_path = categories[selected_key]["target_path"]
        else:
            action_code = "NEW_CATEGORY_CANDIDATE"
            target_path = "/archive/unclassified_review/"

        return {
            "file_name": doc_meta["file_name"],
            "file_path": doc_meta["file_path"],
            "assigned_category": selected_key,
            "confidence_score": confidence,
            "action_code": action_code,
            "target_path": target_path,
            "reasoning": f"Jev matched category '{selected_key}' with score {confidence}."
        }

    # Complete LCEL Pipeline integration
    chain = (
        RunnablePassthrough.assign(prompt=RunnableLambda(prepare_llm_input))
        | jev_chain
        | RunnableLambda(lambda res: post_process_classification(res, chain.config))
    )
    
    return chain
