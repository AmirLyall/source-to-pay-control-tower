#!/usr/bin/env python3
"""
Generate Sample Compliance Documents for S2P Knowledge Assistant

This script generates realistic procurement compliance documents as PDFs
that will be indexed by the Knowledge Assistant for RAG queries.

Documents generated:
- Procurement Policy
- ISO 9001/14001 Requirements Summary
- Supplier Contract Template
- Supplier Code of Conduct
- Compliance Audit Checklist

Usage:
    python scripts/generate_compliance_docs.py --catalog <catalog> --schema <schema>

Or set environment variables:
    S2P_CATALOG, S2P_BRONZE_SCHEMA
"""
import os
import argparse
from datetime import datetime
from io import BytesIO

# Try to import fpdf, fall back to creating text files if not available
try:
    from fpdf import FPDF
    HAS_FPDF = True
except ImportError:
    HAS_FPDF = False
    print("Warning: fpdf not installed. Will create text files instead of PDFs.")
    print("Install with: pip install fpdf2")


class ComplianceDocGenerator:
    """Generate sample compliance documents for S2P operations"""

    def __init__(self, output_dir: str = None):
        self.output_dir = output_dir or "/tmp/compliance_docs"
        os.makedirs(self.output_dir, exist_ok=True)
        self.generated_files = []

    def _create_pdf(self, title: str, sections: list) -> bytes:
        """Create a PDF document with given title and sections"""
        if not HAS_FPDF:
            # Fallback to text format
            content = f"# {title}\n\n"
            content += f"Generated: {datetime.now().strftime('%Y-%m-%d')}\n"
            content += "=" * 60 + "\n\n"
            for section_title, section_content in sections:
                content += f"\n## {section_title}\n\n{section_content}\n"
            return content.encode('utf-8')

        pdf = FPDF()
        pdf.set_auto_page_break(auto=True, margin=15)
        pdf.add_page()

        # Title
        pdf.set_font("Helvetica", "B", 18)
        pdf.cell(0, 15, title, ln=True, align="C")
        pdf.ln(5)

        # Date
        pdf.set_font("Helvetica", "", 10)
        pdf.cell(0, 10, f"Document Date: {datetime.now().strftime('%Y-%m-%d')}", ln=True, align="C")
        pdf.ln(10)

        # Sections
        for section_title, section_content in sections:
            pdf.set_font("Helvetica", "B", 14)
            pdf.cell(0, 10, section_title, ln=True)
            pdf.ln(2)

            pdf.set_font("Helvetica", "", 11)
            # Handle multi-line content
            for line in section_content.split('\n'):
                if line.strip():
                    pdf.multi_cell(0, 6, line.strip())
            pdf.ln(5)

        return pdf.output()

    def generate_procurement_policy(self) -> str:
        """Generate procurement policy document"""
        title = "Corporate Procurement Policy"
        sections = [
            ("1. Purpose and Scope", """
This policy establishes guidelines for all procurement activities within the organization.
It applies to all employees, contractors, and third parties involved in purchasing goods
and services on behalf of the company.

The policy ensures compliance with legal requirements, promotes fair competition,
and maintains ethical standards in supplier relationships.
            """),
            ("2. Procurement Principles", """
2.1 Value for Money: All procurement decisions must consider total cost of ownership,
quality, delivery, and service levels.

2.2 Fair Competition: Procurement processes must be open, fair, and transparent.
Suppliers must be given equal opportunity to compete.

2.3 Ethical Conduct: All procurement activities must be conducted with integrity.
Conflicts of interest must be declared and managed.

2.4 Sustainability: Environmental and social factors must be considered in
supplier selection and contract management.
            """),
            ("3. Approval Thresholds", """
The following approval thresholds apply to all purchase orders:

- Up to $10,000: Department Manager approval
- $10,001 - $50,000: Director approval
- $50,001 - $250,000: VP approval + Finance review
- $250,001 - $1,000,000: C-Level approval + Legal review
- Over $1,000,000: Board approval required

All purchases must have documented business justification and budget allocation.
            """),
            ("4. Supplier Selection", """
4.1 Preferred Suppliers: Use approved suppliers from the Preferred Supplier List
when available. New suppliers require qualification assessment.

4.2 Competitive Bidding: Purchases over $25,000 require minimum 3 competitive bids.
Sole source justification must be documented and approved.

4.3 Supplier Qualification: New suppliers must complete qualification process including:
- Financial stability assessment
- Quality certifications verification
- Reference checks
- Site audit (for strategic suppliers)
            """),
            ("5. Contract Management", """
5.1 All supplier agreements must be documented in formal contracts reviewed by Legal.

5.2 Contract terms must include:
- Pricing and payment terms
- Delivery and performance requirements
- Quality standards and acceptance criteria
- Liability and insurance requirements
- Termination and dispute resolution clauses

5.3 Contracts over $100,000 require annual performance review.
            """),
            ("6. Compliance and Monitoring", """
6.1 All procurement activities are subject to internal audit review.

6.2 Suppliers must comply with company policies including:
- Anti-corruption and bribery policy
- Data protection requirements
- Environmental standards
- Labor and human rights standards

6.3 Non-compliance may result in supplier termination and employee disciplinary action.
            """),
        ]

        content = self._create_pdf(title, sections)
        ext = ".pdf" if HAS_FPDF else ".txt"
        filepath = os.path.join(self.output_dir, f"procurement_policy{ext}")
        with open(filepath, "wb") as f:
            f.write(content)
        self.generated_files.append(filepath)
        return filepath

    def generate_iso_requirements(self) -> str:
        """Generate ISO 9001/14001 requirements summary"""
        title = "ISO 9001 & ISO 14001 Requirements Summary"
        sections = [
            ("ISO 9001:2015 Quality Management", """
ISO 9001 specifies requirements for a quality management system (QMS) when an
organization needs to demonstrate its ability to consistently provide products
and services that meet customer and regulatory requirements.

Key Requirements:
- Context of the organization and interested parties
- Leadership commitment and quality policy
- Risk-based thinking and planning
- Resource management and competence
- Operational planning and control
- Performance evaluation and improvement
            """),
            ("ISO 9001 Documentation Requirements", """
Required documented information includes:
1. Quality policy and objectives
2. Scope of the QMS
3. Process descriptions and interactions
4. Records of monitoring and measurement
5. Internal audit results
6. Management review outputs
7. Nonconformity and corrective action records
8. Evidence of competence

Document control procedures must ensure current versions are available and
obsolete documents are prevented from unintended use.
            """),
            ("ISO 14001:2015 Environmental Management", """
ISO 14001 specifies requirements for an environmental management system (EMS)
that an organization can use to enhance its environmental performance.

Key Requirements:
- Environmental policy and objectives
- Identification of environmental aspects and impacts
- Legal and other requirements compliance
- Operational controls for significant aspects
- Emergency preparedness and response
- Monitoring, measurement, and evaluation
            """),
            ("ISO 14001 Documentation Requirements", """
Required documented information includes:
1. Environmental policy
2. Scope and boundaries of the EMS
3. Significant environmental aspects
4. Legal and compliance obligations
5. Environmental objectives and action plans
6. Operational control procedures
7. Emergency response procedures
8. Monitoring and measurement results

Organizations must evaluate compliance with legal requirements and
other requirements at planned intervals.
            """),
            ("Supplier Requirements for ISO Compliance", """
Suppliers to ISO-certified organizations must:

Quality (ISO 9001):
- Maintain consistent product/service quality
- Provide certificates of conformance
- Support customer audits and inspections
- Implement corrective actions when issues arise
- Maintain quality records for agreed retention period

Environmental (ISO 14001):
- Comply with applicable environmental regulations
- Provide material safety data sheets (MSDS)
- Report hazardous material content
- Support waste reduction and recycling initiatives
- Disclose environmental incidents

Preferred suppliers should obtain their own ISO certifications.
            """),
            ("Audit Requirements", """
Internal Audits:
- Conduct at planned intervals (minimum annually)
- Cover all processes within scope
- Use qualified, independent auditors
- Report findings to management
- Track corrective actions to closure

Certification Audits:
- Stage 1: Documentation review
- Stage 2: Implementation audit
- Surveillance audits: Typically every 6-12 months
- Recertification: Every 3 years

Supplier Audits:
- Risk-based audit program for critical suppliers
- Annual self-assessment questionnaires
- On-site audits for high-risk suppliers
            """),
        ]

        content = self._create_pdf(title, sections)
        ext = ".pdf" if HAS_FPDF else ".txt"
        filepath = os.path.join(self.output_dir, f"iso_requirements_summary{ext}")
        with open(filepath, "wb") as f:
            f.write(content)
        self.generated_files.append(filepath)
        return filepath

    def generate_contract_template(self) -> str:
        """Generate supplier contract template"""
        title = "Supplier Agreement Template"
        sections = [
            ("1. Parties and Definitions", """
This Agreement is entered into between:

BUYER: [Company Name], a [State] corporation ("Buyer")
SUPPLIER: [Supplier Name], a [State] [entity type] ("Supplier")

Definitions:
- "Products" means the goods described in Exhibit A
- "Services" means the services described in Exhibit B
- "Specifications" means the technical requirements in Exhibit C
- "Effective Date" means the date of last signature below
- "Term" means the period from Effective Date until termination
            """),
            ("2. Scope of Work", """
2.1 Supplier agrees to provide Products and/or Services as specified in the
attached Exhibits, in accordance with this Agreement.

2.2 Changes to scope require written amendment signed by both parties.

2.3 Supplier shall perform Services professionally using qualified personnel.

2.4 Supplier shall obtain Buyer approval before subcontracting any work.
            """),
            ("3. Pricing and Payment", """
3.1 Prices are as stated in Exhibit A and are firm for the Term unless
otherwise specified.

3.2 Payment terms: Net 30 days from receipt of valid invoice.

3.3 Invoices must reference Purchase Order number and include:
- Itemized description of Products/Services
- Quantities and unit prices
- Applicable taxes
- Remittance information

3.4 Buyer may withhold payment for disputed amounts pending resolution.
            """),
            ("4. Delivery and Acceptance", """
4.1 Supplier shall deliver Products to the location specified in Purchase Orders.

4.2 Risk of loss transfers to Buyer upon delivery and acceptance.

4.3 Buyer has 30 days to inspect and accept or reject deliveries.

4.4 Rejected Products shall be returned at Supplier's expense.

4.5 Late delivery may result in liquidated damages of 1% per week, up to 10%.
            """),
            ("5. Quality and Warranty", """
5.1 Supplier warrants that Products conform to Specifications and are free
from defects in materials and workmanship for 12 months from acceptance.

5.2 Supplier shall maintain ISO 9001 certification or equivalent quality system.

5.3 Supplier shall implement inspection and testing procedures to ensure quality.

5.4 Upon request, Supplier shall provide certificates of conformance.

5.5 Warranty claims shall be remedied by repair, replacement, or refund at Buyer's option.
            """),
            ("6. Compliance and Ethics", """
6.1 Supplier shall comply with all applicable laws and regulations.

6.2 Supplier shall comply with Buyer's Supplier Code of Conduct.

6.3 Supplier represents that no Products contain conflict minerals sourced
from non-certified smelters.

6.4 Supplier shall maintain appropriate insurance coverage.

6.5 Supplier grants Buyer the right to audit compliance upon reasonable notice.
            """),
            ("7. Confidentiality and IP", """
7.1 Each party shall protect the other's confidential information using
reasonable safeguards.

7.2 Confidential information excludes publicly available information.

7.3 Buyer retains all intellectual property rights in Specifications and designs.

7.4 Work product created by Supplier under this Agreement is work-for-hire
owned by Buyer.
            """),
            ("8. Term and Termination", """
8.1 This Agreement is effective for an initial term of 12 months, automatically
renewing for successive 12-month periods unless terminated.

8.2 Either party may terminate with 90 days written notice.

8.3 Either party may terminate immediately for material breach not cured
within 30 days of notice.

8.4 Upon termination, Supplier shall complete work-in-progress at Buyer's option
and return all Buyer property.
            """),
            ("9. Limitation of Liability", """
9.1 NEITHER PARTY SHALL BE LIABLE FOR INDIRECT, INCIDENTAL, CONSEQUENTIAL,
OR PUNITIVE DAMAGES.

9.2 Supplier's total liability shall not exceed amounts paid under this
Agreement in the preceding 12 months.

9.3 The foregoing limitations do not apply to breaches of confidentiality,
IP infringement, or gross negligence.
            """),
        ]

        content = self._create_pdf(title, sections)
        ext = ".pdf" if HAS_FPDF else ".txt"
        filepath = os.path.join(self.output_dir, f"supplier_contract_template{ext}")
        with open(filepath, "wb") as f:
            f.write(content)
        self.generated_files.append(filepath)
        return filepath

    def generate_code_of_conduct(self) -> str:
        """Generate supplier code of conduct"""
        title = "Supplier Code of Conduct"
        sections = [
            ("Introduction", """
This Supplier Code of Conduct sets forth the standards and expectations for
all suppliers, contractors, and business partners who provide goods or
services to our organization.

We believe that sustainable business relationships are built on shared values
and mutual respect. Compliance with this Code is a condition of doing business
with us.

Suppliers are expected to communicate these standards throughout their own
supply chains and ensure their subcontractors comply.
            """),
            ("Legal Compliance", """
Suppliers must:
- Comply with all applicable laws and regulations in countries of operation
- Obtain and maintain all required permits, licenses, and registrations
- Maintain accurate books and records
- Cooperate with regulatory investigations
- Report violations promptly to appropriate authorities and to us

Anti-Corruption:
- No bribes, kickbacks, or improper payments to anyone
- No facilitation payments
- Accurate recording of all transactions
- Due diligence on third-party representatives
            """),
            ("Labor and Human Rights", """
Suppliers must:
- Prohibit forced labor, human trafficking, and slavery
- Prohibit child labor (minimum age 15 or local legal minimum)
- Respect freedom of association and collective bargaining rights
- Prohibit discrimination in hiring and employment
- Prohibit harassment and abuse in the workplace
- Provide fair wages meeting legal minimums
- Comply with working hour laws including overtime limits
- Maintain safe grievance mechanisms for workers

We reserve the right to audit supplier facilities for compliance.
            """),
            ("Health and Safety", """
Suppliers must:
- Provide safe and healthy working conditions
- Comply with occupational health and safety regulations
- Identify and control workplace hazards
- Provide appropriate personal protective equipment
- Train workers on health and safety procedures
- Maintain emergency preparedness and response plans
- Report and investigate workplace incidents
- Provide access to clean drinking water and sanitary facilities

High-risk work activities require documented safety procedures.
            """),
            ("Environmental Responsibility", """
Suppliers must:
- Comply with all environmental laws and regulations
- Obtain required environmental permits
- Minimize waste, emissions, and resource consumption
- Properly handle and dispose of hazardous materials
- Implement pollution prevention measures
- Support recycling and circular economy initiatives
- Disclose environmental risks and incidents
- Set environmental improvement targets

Preferred suppliers maintain ISO 14001 certification or equivalent EMS.
            """),
            ("Quality and Product Safety", """
Suppliers must:
- Deliver products meeting agreed specifications
- Maintain quality management systems (ISO 9001 preferred)
- Conduct incoming, in-process, and final inspection
- Maintain traceability throughout production
- Implement change control procedures
- Support product recalls when necessary
- Report quality issues promptly
- Provide certificates of conformance upon request
            """),
            ("Data Protection and Security", """
Suppliers with access to our data must:
- Comply with applicable data protection laws (GDPR, CCPA, etc.)
- Implement appropriate technical and organizational security measures
- Process personal data only as authorized
- Report data breaches promptly
- Return or destroy data upon contract termination
- Train employees on data protection requirements
- Conduct regular security assessments
            """),
            ("Monitoring and Enforcement", """
We monitor supplier compliance through:
- Self-assessment questionnaires
- On-site audits (announced and unannounced)
- Third-party audits
- Performance metrics and scorecards
- Incident investigation

Non-compliance consequences:
- Corrective action requirements
- Increased monitoring
- Suspension of new business
- Contract termination
- Legal action where appropriate

We encourage suppliers to report concerns confidentially through our
ethics hotline without fear of retaliation.
            """),
        ]

        content = self._create_pdf(title, sections)
        ext = ".pdf" if HAS_FPDF else ".txt"
        filepath = os.path.join(self.output_dir, f"supplier_code_of_conduct{ext}")
        with open(filepath, "wb") as f:
            f.write(content)
        self.generated_files.append(filepath)
        return filepath

    def generate_audit_checklist(self) -> str:
        """Generate compliance audit checklist"""
        title = "Supplier Compliance Audit Checklist"
        sections = [
            ("1. Documentation Review", """
[ ] Business license and registration current
[ ] Quality certifications (ISO 9001, etc.) valid
[ ] Environmental certifications (ISO 14001, etc.) valid
[ ] Insurance certificates current and adequate
[ ] Financial statements available (last 2 years)
[ ] Organization chart provided
[ ] Key personnel identified with qualifications
[ ] Subcontractor list provided
[ ] Customer reference list provided
            """),
            ("2. Quality Management", """
[ ] Quality policy documented and communicated
[ ] Quality objectives established and tracked
[ ] Quality manual current
[ ] Procedures documented for key processes
[ ] Work instructions available at point of use
[ ] Inspection and test plans defined
[ ] Calibration program for measuring equipment
[ ] Control of nonconforming product documented
[ ] Corrective action process effective
[ ] Internal audit program implemented
[ ] Management review conducted regularly
            """),
            ("3. Production and Operations", """
[ ] Production planning process defined
[ ] Capacity adequate for committed volumes
[ ] Equipment maintenance program in place
[ ] Process controls documented and followed
[ ] Statistical process control used where appropriate
[ ] Traceability system effective
[ ] Change control process implemented
[ ] First article inspection performed
[ ] In-process inspection conducted
[ ] Final inspection before shipment
            """),
            ("4. Environmental Compliance", """
[ ] Environmental policy established
[ ] Environmental aspects identified
[ ] Legal requirements identified and tracked
[ ] Environmental objectives and targets set
[ ] Waste management procedures in place
[ ] Hazardous materials properly stored
[ ] Spill prevention measures implemented
[ ] Air emissions controlled and monitored
[ ] Wastewater properly treated/disposed
[ ] Energy efficiency initiatives in place
[ ] Environmental training conducted
[ ] Emergency response plan tested
            """),
            ("5. Health and Safety", """
[ ] Safety policy communicated to all employees
[ ] Hazard identification and risk assessment done
[ ] Safety training records maintained
[ ] PPE requirements defined and enforced
[ ] Accident/incident reporting procedure in place
[ ] First aid facilities adequate
[ ] Fire safety equipment maintained
[ ] Emergency evacuation plan tested
[ ] OSHA 300 log maintained (if applicable)
[ ] Workers' compensation coverage current
[ ] Safety committee active (if required)
            """),
            ("6. Labor and Ethics", """
[ ] Employment policies documented
[ ] Minimum age verification performed
[ ] Working hours documented and legal
[ ] Wages meet legal requirements
[ ] Overtime properly compensated
[ ] Discrimination prohibited and enforced
[ ] Harassment policy in place
[ ] Grievance mechanism available
[ ] Freedom of association respected
[ ] No forced labor indicators observed
[ ] Ethics/compliance hotline available
            """),
            ("7. Information Security", """
[ ] Information security policy in place
[ ] Access controls implemented
[ ] Data classification scheme used
[ ] Backup procedures documented and tested
[ ] Incident response plan defined
[ ] Employee security awareness training
[ ] Visitor management procedures
[ ] Physical security adequate
[ ] Network security measures in place
[ ] Third-party security requirements defined
            """),
            ("8. Supply Chain Management", """
[ ] Supplier qualification process defined
[ ] Approved supplier list maintained
[ ] Supplier performance monitored
[ ] Incoming inspection performed
[ ] Supplier corrective actions tracked
[ ] Critical suppliers identified
[ ] Supply chain risk assessment done
[ ] Business continuity plan in place
[ ] Conflict minerals compliance verified
            """),
            ("Audit Summary", """
Audit Date: _______________
Auditor(s): _______________
Supplier: _______________

Overall Score: _____ / 100

Critical Findings (require immediate action):


Major Findings (require corrective action within 30 days):


Minor Findings (require corrective action within 90 days):


Observations (opportunities for improvement):


Auditor Signature: _______________  Date: _______________

Supplier Representative: _______________  Date: _______________
            """),
        ]

        content = self._create_pdf(title, sections)
        ext = ".pdf" if HAS_FPDF else ".txt"
        filepath = os.path.join(self.output_dir, f"compliance_audit_checklist{ext}")
        with open(filepath, "wb") as f:
            f.write(content)
        self.generated_files.append(filepath)
        return filepath

    def generate_all(self) -> list:
        """Generate all compliance documents"""
        print("Generating compliance documents...")

        self.generate_procurement_policy()
        print("  - Procurement Policy")

        self.generate_iso_requirements()
        print("  - ISO Requirements Summary")

        self.generate_contract_template()
        print("  - Supplier Contract Template")

        self.generate_code_of_conduct()
        print("  - Supplier Code of Conduct")

        self.generate_audit_checklist()
        print("  - Compliance Audit Checklist")

        print(f"\nGenerated {len(self.generated_files)} documents in {self.output_dir}")
        return self.generated_files


def upload_to_volume(files: list, catalog: str, schema: str, volume_name: str = "compliance_documents"):
    """Upload generated files to Databricks Volume"""
    from databricks.sdk import WorkspaceClient

    w = WorkspaceClient()
    volume_path = f"/Volumes/{catalog}/{schema}/{volume_name}"

    print(f"\nUploading to {volume_path}...")

    for filepath in files:
        filename = os.path.basename(filepath)
        target_path = f"{volume_path}/{filename}"

        try:
            with open(filepath, "rb") as f:
                w.files.upload(target_path, f, overwrite=True)
            print(f"  Uploaded: {filename}")
        except Exception as e:
            print(f"  Error uploading {filename}: {e}")

    print(f"\nUpload complete. Files available at: {volume_path}")
    return volume_path


def main():
    parser = argparse.ArgumentParser(description="Generate S2P Compliance Documents")
    parser.add_argument("--catalog", default=os.environ.get("S2P_CATALOG"),
                        help="Unity Catalog name")
    parser.add_argument("--schema", default=os.environ.get("S2P_BRONZE_SCHEMA", "s2p_bronze"),
                        help="Schema for compliance volume")
    parser.add_argument("--volume", default="compliance_documents",
                        help="Volume name for documents")
    parser.add_argument("--output-dir", default="/tmp/compliance_docs",
                        help="Local output directory")
    parser.add_argument("--upload", action="store_true",
                        help="Upload to Databricks Volume after generation")

    args = parser.parse_args()

    # Generate documents
    generator = ComplianceDocGenerator(output_dir=args.output_dir)
    files = generator.generate_all()

    # Upload if requested and catalog is provided
    if args.upload:
        if not args.catalog:
            print("\nError: --catalog required for upload (or set S2P_CATALOG env var)")
            return 1
        upload_to_volume(files, args.catalog, args.schema, args.volume)

    return 0


if __name__ == "__main__":
    exit(main())
