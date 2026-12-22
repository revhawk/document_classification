import os
import fitz  # PyMuPDF
from bs4 import BeautifulSoup
from docx import Document


def extract_document_signature(file_path: str) -> dict:
    """Extracts structural metadata, visual titles, and top text snippets.
    
    Includes a zero-cost guardrail for empty/corrupt files (text_len < 20).
    """
    ext = os.path.splitext(file_path)[1].lower()
    title = ""
    top_heading = ""
    text_snippet = ""
    
    try:
        if ext == ".pdf":
            with fitz.open(file_path) as doc:
                if len(doc) > 0:
                    page = doc[0]
                    text_snippet = page.get_text("text")[:1500].strip()
                    
                    # Extract largest font text block on Page 1 as primary heading
                    blocks = page.get_text("dict").get("blocks", [])
                    max_size = 0.0
                    for b in blocks:
                        if "lines" in b:
                            for line in b["lines"]:
                                for span in line["spans"]:
                                    if span["size"] > max_size and span["text"].strip():
                                        max_size = span["size"]
                                        top_heading = span["text"].strip()
                    
                    title = doc.metadata.get("title", "") or top_heading

        elif ext in [".html", ".htm"]:
            with open(file_path, "r", encoding="utf-8", errors="ignore") as f:
                soup = BeautifulSoup(f.read(), "html.parser")
                title = soup.title.string.strip() if soup.title and soup.title.string else ""
                h1 = soup.find("h1")
                top_heading = h1.get_text().strip() if h1 else ""
                text_snippet = soup.get_text(separator=" ", strip=True)[:1500]

        elif ext == ".docx":
            doc = Document(file_path)
            paragraphs = [p.text.strip() for p in doc.paragraphs if p.text.strip()]
            if paragraphs:
                top_heading = paragraphs[0]
                title = top_heading
                text_snippet = " ".join(paragraphs)[:1500]

        elif ext == ".txt":
            with open(file_path, "r", encoding="utf-8", errors="ignore") as f:
                text_snippet = f.read(1500).strip()
                lines = [line.strip() for line in text_snippet.splitlines() if line.strip()]
                top_heading = lines[0] if lines else ""
                title = top_heading

    except Exception as e:
        # File parsing failure triggers zero-cost guardrail
        return {
            "file_name": os.path.basename(file_path),
            "file_path": file_path,
            "title": "",
            "top_heading": "",
            "text_snippet": "",
            "text_length": 0,
            "is_corrupt_or_empty": True,
            "error_log": str(e)
        }

    clean_snippet = " ".join(text_snippet.split())
    text_len = len(clean_snippet)
    
    return {
        "file_name": os.path.basename(file_path),
        "file_path": file_path,
        "title": title[:200],
        "top_heading": top_heading[:200],
        "text_snippet": clean_snippet,
        "text_length": text_len,
        "is_corrupt_or_empty": text_len < 20,
        "error_log": None
    }
