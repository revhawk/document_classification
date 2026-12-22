import os
import glob
import pandas as pd
from concurrent.futures import ThreadPoolExecutor, as_completed
import openpyxl
from openpyxl.styles import Font, PatternFill, Alignment, Border, Side
from openpyxl.utils import get_column_letter

from extractor import extract_document_signature
from classifier_chain import build_remediation_chain


def process_single_file(file_path: str, chain) -> dict:
    signature = extract_document_signature(file_path)
    # Pass metadata via configuration context to retain traceability
    result = chain.invoke(signature, config={"input_doc": signature})
    return result


def execute_batch_remediation(input_directory: str, output_excel: str, max_workers: int = 20):
    print(f"Scanning target directory: {input_directory}")
    supported_extensions = ("*.pdf", "*.html", "*.htm", "*.docx", "*.txt")
    file_list = []
    for ext in supported_extensions:
        file_list.extend(glob.glob(os.path.join(input_directory, "**", ext), recursive=True))
        
    print(f"Identified {len(file_list)} total candidate files for processing.")
    
    chain = build_remediation_chain()
    results = []
    
    # Process files concurrently using ThreadPoolExecutor
    with ThreadPoolExecutor(max_workers=max_workers) as executor:
        futures = {executor.submit(process_single_file, f, chain): f for f in file_list}
        for idx, future in enumerate(as_completed(futures), 1):
            try:
                data = future.result()
                results.append(data)
            except Exception as exc:
                results.append({
                    "file_name": os.path.basename(futures[future]),
                    "file_path": futures[future],
                    "assigned_category": "ERROR",
                    "confidence_score": 0.0,
                    "action_code": "UNREADABLE_SOURCE",
                    "target_path": "N/A - PROCESSING FAILURE",
                    "reasoning": str(exc)
                })
            if idx % 1000 == 0 or idx == len(file_list):
                print(f"Processed {idx}/{len(file_list)} documents...")

    df_manifest = pd.DataFrame(results)

    # Construct Executive Summary Aggregations
    summary_data = []
    total_docs = len(df_manifest)
    
    for code in ["AUTO_APPLY", "REVIEW_AMBIGUOUS", "NEW_CATEGORY_CANDIDATE", "UNREADABLE_SOURCE"]:
        sub_df = df_manifest[df_manifest["action_code"] == code]
        count = len(sub_df)
        pct = (count / total_docs * 100) if total_docs > 0 else 0.0
        avg_conf = sub_df["confidence_score"].mean() if count > 0 else 0.0
        
        summary_data.append({
            "Action Code": code,
            "Total Document Count": count,
            "Percentage of Batch": f"{pct:.2f}%",
            "Mean Confidence Score": round(avg_conf, 4)
        })
        
    df_summary = pd.DataFrame(summary_data)

    # Export to formatted Excel workbook using openpyxl
    with pd.ExcelWriter(output_excel, engine="openpyxl") as writer:
        df_manifest.to_excel(writer, sheet_name="Remediation_Manifest", index=False)
        df_summary.to_excel(writer, sheet_name="Executive_Summary", index=False)
        
    style_excel_output(output_excel)
    print(f"Batch remediation process completed successfully. Manifest: {output_excel}")


def style_excel_output(excel_file: str):
    wb = openpyxl.load_workbook(excel_file)
    
    header_fill = PatternFill(start_color="F8FAFC", end_color="F8FAFC", fill_type="solid")
    header_font = Font(name="Inter", size=10, bold=True, color="0F172A")
    data_font = Font(name="Inter", size=9.5, color="334155")
    thin_border = Border(
        left=Side(style=None),
        right=Side(style=None),
        top=Side(style="thin", color="CBD5E1"),
        bottom=Side(style="thin", color="CBD5E1")
    )
    
    for sheet_name in wb.sheetnames:
        ws = wb[sheet_name]
        ws.views.sheetView[0].showGridLines = True
        
        # Style Header Row
        for cell in ws[1]:
            cell.fill = header_fill
            cell.font = header_font
            cell.alignment = Alignment(horizontal="left", vertical="center")
            
        # Style Data Rows
        for row in ws.iter_rows(min_row=2):
            for cell in row:
                cell.font = data_font
                cell.border = thin_border
                cell.alignment = Alignment(horizontal="left", vertical="center")
                if isinstance(cell.value, float):
                    cell.number_format = "0.0000"

        # Auto-fit Column Widths
        for col in ws.columns:
            max_len = max(len(str(cell.value or "")) for cell in col)
            col_letter = get_column_letter(col[0].column)
            ws.column_dimensions[col_letter].width = min(max(max_len + 3, 12), 60)
            
    wb.save(excel_file)


if __name__ == "__main__":
    # Example execution configuration
    INPUT_DIR = "./unclassified_documents_70k"
    OUTPUT_MANIFEST = "remediation_manifest.xlsx"
    
    if os.path.exists(INPUT_DIR):
        execute_batch_remediation(INPUT_DIR, OUTPUT_MANIFEST, max_workers=25)
    else:
        print(f"Directory {INPUT_DIR} does not exist. Please specify a valid folder path.")
