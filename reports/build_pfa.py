from pathlib import Path
from copy import deepcopy
import re, shutil, hashlib
from docx import Document
from docx.enum.section import WD_SECTION
from docx.enum.text import WD_ALIGN_PARAGRAPH
from docx.enum.table import WD_TABLE_ALIGNMENT
from docx.shared import Cm, Inches, Pt, RGBColor
from docx.oxml import OxmlElement
from docx.oxml.ns import qn

ROOT=Path(__file__).resolve().parent
REF=Path('/tmp/codex-remote-attachments/01a250f8-fb69-7210-9406-18f024bfb45e/625CF916-C18F-4E97-8919-F754D5A571A4/1-Template-PFA-IADATA.docx')
OUT=ROOT/'Rapport_Processus_Decisionnel_Big_Data.docx'
assert hashlib.sha256(REF.read_bytes()).hexdigest()=='4bf8f3bddf7e6497f417172dd3b4471e25843baea7dd804d9cdb8d23902c80b7'
shutil.copyfile(REF,OUT)
doc=Document(OUT)
# Retain the template's actual cover drawing and its unique rich TOC control.
body=doc._element.body
cover_paras=list(doc.paragraphs[:14]); toc=deepcopy(body.xpath('.//w:sdt')[0]); end_sect=body.sectPr
keep={id(x._p) for x in cover_paras}
for element in list(body):
    if element is not end_sect and id(element) not in keep:
        body.remove(element)

def replace(p,value):
    if p.runs:
        p.runs[0].text=value
        for run in p.runs[1:]: run.text=''
    else: p.add_run(value)
replace(cover_paras[6], 'Energy Demand\nForecasting Platform')
replace(cover_paras[1], 'PROJET DE MATIÈRE')
replace(cover_paras[2], 'Processus décisionnel Big Data')
cover_paras[6].runs[0].font.size=Pt(26)
replace(cover_paras[9], 'Daouki Aymane\nNassim Niema\nBadri Sofia')
cover_paras[9].runs[0].font.size=Pt(15)
cover_paras[8].paragraph_format.space_before=Pt(34)
cover_paras[9].paragraph_format.space_after=Pt(0)
# User requested no supervisor section.
for p in (cover_paras[10],cover_paras[11]): p._element.getparent().remove(p._element)
replace(cover_paras[12], 'Année universitaire : 2026 / 2027')
cover_paras[12].paragraph_format.space_before=Pt(35)

# The template recommends A4 and 2.5 cm margins for its body.
front=doc.sections[-1]
front.page_width=Cm(21); front.page_height=Cm(29.7)
front.left_margin=front.right_margin=front.top_margin=front.bottom_margin=Cm(2.5)
front.header.is_linked_to_previous=False; front.footer.is_linked_to_previous=False
for container in (front.header,front.footer):
    for p in container.paragraphs: p.clear()

styles=doc.styles
normal=styles['Normal']; normal.font.name='Times New Roman'; normal.font.size=Pt(12); normal.font.color.rgb=RGBColor(0,0,0)
normal.paragraph_format.line_spacing=1.5; normal.paragraph_format.space_before=Pt(6); normal.paragraph_format.space_after=Pt(6)
normal.paragraph_format.first_line_indent=Cm(.8); normal.paragraph_format.alignment=WD_ALIGN_PARAGRAPH.JUSTIFY
for name,size in [('Heading 1',16),('Heading 2',13)]:
    s=styles[name]; s.font.name='Times New Roman'; s.font.size=Pt(size); s.font.bold=True; s.font.italic=False; s.font.color.rgb=RGBColor(0,0,0)
    s.paragraph_format.first_line_indent=Cm(0); s.paragraph_format.line_spacing=1.15; s.paragraph_format.space_before=Pt(8); s.paragraph_format.space_after=Pt(8); s.paragraph_format.keep_with_next=True

# Keep the TOC content control's rich structure; update its visible text only and hide unused guide entries.
W='{http://schemas.openxmlformats.org/wordprocessingml/2006/main}'
entries=[('Introduction générale','1','energy_intro'),('Chapitre 1 : Présentation du cadre du projet','2','energy_ch1'),('Chapitre 2 : Spécification des besoins','4','energy_ch2'),('Chapitre 3 : Conception du système','6','energy_ch3'),('Chapitre 4 : Réalisation du système','10','energy_ch4'),('Conclusion générale','18','energy_conclusion'),('Bibliographie et nétographie','18','energy_conclusion')]
paras=toc.findall('./'+W+'sdtContent/'+W+'p')
for idx,el in enumerate(paras):
    ts=el.findall('.//'+W+'t'); ppr=el.find(W+'pPr')
    if idx < len(entries):
        label,number,anchor=entries[idx]
        for node in ts: node.text=''
        if ts: ts[0].text=label; ts[-1].text=number
        link=el.find('.//'+W+'hyperlink')
        if link is not None: link.set(W+'anchor',anchor)
        if ppr is not None:
            ps=ppr.find(W+'pStyle')
            if ps is not None: ps.set(W+'val','Normal')
            num=ppr.find(W+'numPr')
            if num is not None:
                nid=num.find(W+'numId')
                if nid is None: nid=OxmlElement('w:numId'); num.append(nid)
                nid.set(W+'val','0')
            ind=ppr.find(W+'ind')
            if ind is None: ind=OxmlElement('w:ind'); ppr.append(ind)
            ind.set(W+'left','0'); ind.set(W+'firstLine','0')
            spacing=ppr.find(W+'spacing')
            if spacing is None: spacing=OxmlElement('w:spacing'); ppr.append(spacing)
            spacing.set(W+'before','0'); spacing.set(W+'after','80'); spacing.set(W+'line','240'); spacing.set(W+'lineRule','auto')
    else:
        for node in ts: node.text=''
        if ppr is None: ppr=OxmlElement('w:pPr'); el.insert(0,ppr)
        ps=ppr.find(W+'pStyle')
        if ps is not None: ps.set(W+'val','Normal')
        markpr=ppr.find(W+'rPr')
        if markpr is None: markpr=OxmlElement('w:rPr'); ppr.append(markpr)
        markpr.append(OxmlElement('w:vanish'))
        sz=OxmlElement('w:sz'); sz.set(W+'val','2'); markpr.append(sz)
        num=ppr.find(W+'numPr')
        if num is not None:
            nid=num.find(W+'numId')
            if nid is None: nid=OxmlElement('w:numId'); num.append(nid)
            nid.set(W+'val','0')
        spacing=ppr.find(W+'spacing')
        if spacing is None: spacing=OxmlElement('w:spacing'); ppr.append(spacing)
        for k,v in [('before','0'),('after','0'),('line','1'),('lineRule','exact')]: spacing.set(W+k,v)
        for run in el.findall('.//'+W+'r'):
            rpr=run.find(W+'rPr')
            if rpr is None: rpr=OxmlElement('w:rPr'); run.insert(0,rpr)
            vanish=OxmlElement('w:vanish'); rpr.append(vanish)

heading=doc.add_paragraph('Table des matières',style='Heading 1'); heading.alignment=WD_ALIGN_PARAGRAPH.CENTER
body.sectPr.addprevious(toc)
doc.add_paragraph('Liste des figures',style='Heading 2')
for line in ['Figure 1 — Architecture et circulation des données ........ 6', 'Figure 2 — Cube décisionnel Streamlit ............................ 7', 'Figure 3 — Découpage temporel du backtest ................ 12', 'Figure 4 — Résultats de validation ML .......................... 12', 'Figure 5 — Vue générale Streamlit ................................ 14', 'Figure 6 — Observations de services Grafana .............. 15', 'Figure 7 — Catalogue de données Streamlit .................. 16']:
    p=doc.add_paragraph(line); p.paragraph_format.first_line_indent=Cm(0); p.paragraph_format.line_spacing=1; p.paragraph_format.space_before=Pt(0); p.paragraph_format.space_after=Pt(1)
    for r in p.runs:r.font.size=Pt(10)

sec=doc.add_section(WD_SECTION.NEW_PAGE)
sec.left_margin=sec.right_margin=sec.top_margin=sec.bottom_margin=Cm(2.5)
sec.header.is_linked_to_previous=False; sec.footer.is_linked_to_previous=False
for p in sec.header.paragraphs:p.clear()
foot=sec.footer.paragraphs[0]; foot.clear(); foot.alignment=WD_ALIGN_PARAGRAPH.RIGHT
r=foot.add_run('Energy Demand Forecasting Platform  |  ');r.italic=True;r.font.name='Times New Roman';r.font.size=Pt(9)
fld=OxmlElement('w:fldSimple');fld.set(qn('w:instr'),'PAGE');foot._p.append(fld)
num=sec._sectPr.find(qn('w:pgNumType'))
if num is None:num=OxmlElement('w:pgNumType');sec._sectPr.append(num)
num.set(qn('w:start'),'1')

bookmarks={}
def mark(p, name):
    n=str(5000+len(bookmarks)); start=OxmlElement('w:bookmarkStart'); start.set(qn('w:id'),n);start.set(qn('w:name'),name)
    end=OxmlElement('w:bookmarkEnd');end.set(qn('w:id'),n);p._p.insert(0,start);p._p.append(end);bookmarks[name]=True

def newpage(title, bookmark=None, first=False, subtitle=None):
    if not first: doc.add_page_break()
    if bookmark or not title.startswith('Chapitre '):
        q=doc.add_paragraph(title,style='Heading 1')
        if title=='Introduction générale':q.alignment=WD_ALIGN_PARAGRAPH.CENTER
        if bookmark: mark(q,bookmark)
    if subtitle: doc.add_paragraph(subtitle,style='Heading 2')

def p(text): doc.add_paragraph(text)
def h(text): doc.add_paragraph(text,style='Heading 2')
def bullet(text):
    q=doc.add_paragraph('•  '+text);q.alignment=WD_ALIGN_PARAGRAPH.LEFT;q.paragraph_format.left_indent=Cm(.6);q.paragraph_format.first_line_indent=Cm(-.4);q.paragraph_format.line_spacing=1.2;q.paragraph_format.space_before=Pt(2);q.paragraph_format.space_after=Pt(2)
def image_file(name,width=5.8,caption=''):
    q=doc.add_paragraph();q.paragraph_format.first_line_indent=Cm(0);q.paragraph_format.space_before=Pt(2);q.paragraph_format.space_after=Pt(2);q.alignment=WD_ALIGN_PARAGRAPH.CENTER
    q.add_run().add_picture(str(ROOT/'assets'/name),width=Inches(min(width,5.7)))
    if caption:
        q=doc.add_paragraph(caption);q.alignment=WD_ALIGN_PARAGRAPH.CENTER;q.paragraph_format.first_line_indent=Cm(0);q.paragraph_format.line_spacing=1;q.paragraph_format.space_before=Pt(1);q.paragraph_format.space_after=Pt(3)
        for r in q.runs:r.italic=True;r.font.name='Times New Roman';r.font.size=Pt(9)
def table(headers,rows,widths=None):
    t=doc.add_table(rows=1,cols=len(headers));t.alignment=WD_TABLE_ALIGNMENT.CENTER;t.style='Normal Table';t.autofit=True
    borders=OxmlElement('w:tblBorders')
    for edge in ('top','left','bottom','right','insideH','insideV'):
        b=OxmlElement('w:'+edge);b.set(qn('w:val'),'single');b.set(qn('w:sz'),'4');b.set(qn('w:color'),'B0B0B0');borders.append(b)
    t._tbl.tblPr.append(borders)
    for i,x in enumerate(headers):t.rows[0].cells[i].text=x
    for row in rows:
        c=t.add_row().cells
        for i,x in enumerate(row):c[i].text=str(x)
    for row in t.rows:
        for cell in row.cells:
            for para in cell.paragraphs:
                para.paragraph_format.first_line_indent=Cm(0);para.paragraph_format.line_spacing=1.0;para.paragraph_format.space_before=Pt(2);para.paragraph_format.space_after=Pt(2)
                for r in para.runs:r.font.name='Times New Roman';r.font.size=Pt(10)
    for cell in t.rows[0].cells:
        for r in cell.paragraphs[0].runs:r.bold=True

# Reuse the factual body and captures from the previously verified report.
source=(ROOT/'build_report.py').read_text()
pattern=re.compile(r"^page\('(\d+)  ([^']+)'\)\n",re.MULTILINE)
matches=list(pattern.finditer(source)); blocks={}
for i,m in enumerate(matches):
    end=matches[i+1].start() if i+1<len(matches) else source.index('doc.core_properties.title',m.end())
    blocks[m.group(2)]=source[m.end():end]
def old(name): exec(blocks[name],globals())

newpage('Introduction générale','energy_intro',first=True)
old('Problématique métier')
newpage('Chapitre 1 : Présentation du cadre du projet','energy_ch1',subtitle='1.1 Source de données et domaine métier')
old('Données et source Elexon')
newpage('Chapitre 1 : Présentation du cadre du projet',subtitle='1.2 Objectifs et démarche')
p('Nous cherchons à mettre à disposition une chaîne décisionnelle qui relie les observations de charge électrique à des indicateurs compréhensibles. Les utilisateurs peuvent étudier la variation de la demande, vérifier la couverture de la période et comparer une estimation avec une méthode de référence.')
p('Le cas d’usage concerne une série agrégée de Grande-Bretagne. La donnée source est mise à jour par Elexon et récupérée par API. La puissance est exprimée en MW ; l’énergie estimée en MWh nécessite de prendre en compte la durée de chaque intervalle observé.')
p('La démarche est incrémentale : nous vérifions d’abord la collecte et le contrat, puis les transformations, la restitution et les expériences. Chaque résultat est associé à un snapshot ou à un run afin de faciliter sa reproduction et sa présentation.')
p('Ce chapitre a présenté le contexte et les objectifs. Le chapitre suivant précise les fonctions attendues de la plateforme et les contraintes techniques qui guident sa conception.')
newpage('Chapitre 2 : Spécification des besoins','energy_ch2',subtitle='2.1 Besoins fonctionnels')
p('La plateforme doit collecter les réponses Elexon en historique et en flux, conserver les données brutes, normaliser les observations et publier des agrégats exploitables. Les chemins batch et streaming doivent pouvoir être réconciliés dans une vue cohérente.')
for x in ['Consulter la demande observée et sélectionner une période ;','Explorer les indicateurs par mois, journée et heure locale ;','Comparer des modèles prédictifs à une baseline sur des périodes chronologiques ;','Consulter les expériences, le catalogue et les observations de supervision.']: bullet(x)
h('2.2 Besoins non fonctionnels')
p('La solution doit rester reproductible en local sur Apple Silicon, préserver les données réelles et séparer les accès de lecture et d’écriture. Les résultats affichés doivent conserver leur unité, leur origine et leur période. Les tests unitaires s’exécutent sans accès réseau par défaut.')
newpage('Chapitre 2 : Spécification des besoins',subtitle='2.3 Acteurs et scénario d’utilisation')
p('L’utilisateur métier consulte le tableau de bord, choisit une période et interprète les indicateurs de demande et de couverture. L’opérateur technique démarre les services, exécute les traitements, consulte les contrôles et surveille les observations des composants.')
h('Cas d’utilisation : analyser une période')
for x in ['Précondition : les observations contrôlées sont disponibles dans PostgreSQL ;','Scénario : choisir une période puis consulter la moyenne, le pic et la couverture ;','Postcondition : les graphiques présentent les observations réellement disponibles ;','Cas sans données : l’interface indique que la période ne contient aucune observation.']: bullet(x)
p('L’analyste de données peut également sélectionner une année et un mois dans le cube décisionnel, puis examiner les profils horaires. La qualité de la lecture dépend de la couverture de chaque période ; une valeur absente n’est pas convertie en valeur inventée.')
p('Ces besoins distinguent la consultation métier de l’exécution technique. Le chapitre suivant présente la conception de la chaîne et de ses données.')
newpage('Chapitre 3 : Conception du système','energy_ch3',subtitle='3.1 Architecture Lambda et médaillon')
old('Architecture générale')
newpage('Chapitre 3 : Conception du système',subtitle='3.2 Modèle relationnel et cube')
old('Entrepôt et cube décisionnel')
newpage('Chapitre 3 : Conception du système',subtitle='3.3 Préparation des variables prédictives')
old('Préparation de la prévision')
newpage('Chapitre 3 : Conception du système',subtitle='3.4 Conception des chemins batch et flux')
p('Le chemin batch interroge l’API par fenêtres d’au plus sept jours. Chaque réponse est conservée avec un manifest, une empreinte et un checkpoint. Les fenêtres peuvent se recouvrir ; la couche Silver est responsable du choix de la révision par clé métier.')
p('Le chemin de flux s’appuie sur NiFi, Kafka et Spark Structured Streaming. Le pont archive les réponses NiFi et adapte chaque observation ; les marqueurs de commit permettent à la réconciliation de sélectionner les lots réels confirmés. Les replays sont isolés des indicateurs métier.')
p('Bronze conserve les objets bruts et les preuves. Silver vérifie les champs et les règles de calendrier, puis Gold calcule des indicateurs par heure, jour et semaine. PostgreSQL charge les faits et expose un cube. La séparation de ces responsabilités facilite la vérification des transformations.')
p('Les empreintes et manifests permettent d’associer les résultats aux entrées effectivement capturées. La conception évite de considérer une publication brute comme une observation unique ou une valeur agrégée comme une mesure individuelle.')
newpage('Chapitre 4 : Réalisation du système','energy_ch4',subtitle='4.1 Qualité et couche Silver')
old('Silver et contrôles qualité')
newpage('Chapitre 4 : Réalisation du système',subtitle='4.2 Agrégats métier')
old('Gold et indicateurs métier')
newpage('Chapitre 4 : Réalisation du système',subtitle='4.3 Résultats de prévision')
old('Résultats du modèle')
newpage('Chapitre 4 : Réalisation du système',subtitle='4.4 Orchestration et suivi MLflow')
old('Orchestration et suivi MLflow')
newpage('Chapitre 4 : Réalisation du système',subtitle='4.5 Interface décisionnelle')
old('Dashboard métier')
newpage('Chapitre 4 : Réalisation du système',subtitle='4.6 Supervision')
old('Monitoring opérationnel')
p('Lors de cette capture, certains services étaient arrêtés ou injoignables ; les indicateurs correspondent à cet instant et ne constituent pas une preuve de disponibilité permanente.')
newpage('Chapitre 4 : Réalisation du système',subtitle='4.7 Catalogue et traçabilité')
old('Catalogue et traçabilité')
newpage('Chapitre 4 : Réalisation du système',subtitle='4.8 Validation et gouvernance')
p('La validation combine des tests hors réseau, des tests d’intégration locaux et des comparaisons sur données Elexon. Les tests vérifient notamment la normalisation, les changements d’heure, les transactions, le cube et les observations de service.')
table(['Vérification','Résultat documenté'], [('Tests unitaires','70 réussis'),('Tests PostgreSQL ciblés','7 réussis'),('Silver Delta','17 721 lignes comparées'),('Cube analytique','12 258 groupes comparés'),('Monitoring','Arrêt et reprise de l’API détectés')])
p('Les services de lecture disposent d’un rôle PostgreSQL dédié. Le collecteur de supervision utilise un rôle distinct pour enregistrer ses sondes. Le catalogue versionné documente les ressources, les champs sélectionnés et les relations amont.')
p('Les données ATL utilisées sont agrégées et ne décrivent pas individuellement des clients. Les configurations et identifiants du projet sont destinés à l’environnement local ; une étude spécifique serait nécessaire pour tout nouvel usage impliquant des données personnelles.')
newpage('Conclusion générale','energy_conclusion')
p('Ce projet relie les données publiques Elexon à une plateforme de suivi et d’analyse de la demande électrique. Nous avons présenté la collecte, le médaillon, les contrôles qualité, le cube décisionnel, les interfaces et l’évaluation des modèles. Les résultats illustrent la variation de la demande et permettent de comparer une prévision à une baseline sur un historique réel.')
p('La provenance, la couverture et le protocole chronologique accompagnent les indicateurs afin de rendre leur interprétation vérifiable. Les snapshots et les expériences MLflow fournissent des points de référence pour reproduire les calculs et expliquer les décisions techniques lors de la soutenance.')
h('Bibliographie et nétographie')
for x in ['Documentation officielle — Elexon BMRS, Actual Total Load : https://bmrs.elexon.co.uk/api-documentation/endpoint/demand/actual/total','Documentation officielle — Elexon Developer Portal : https://developer.data.elexon.co.uk/','Documentation interne — contrat, architecture et ML : docs/data-contract.md, docs/architecture.md et docs/ml.md.','Documentation interne — cube, catalogue et supervision : docs/cube-decisionnel.md, docs/catalogue.md et docs/grafana.md.','Suivi interne des essais et des snapshots : STATUS.md.']: bullet(x)
# Tell Word to refresh fields such as page numbers on opening; TOC entries are cached text.
settings=doc.settings.element
update=settings.find(qn('w:updateFields'))
if update is None:update=OxmlElement('w:updateFields');settings.append(update)
update.set(qn('w:val'),'true')
doc.core_properties.title='Energy Demand Forecasting Platform'
doc.core_properties.author='Daouki Aymane, Nassim Niema, Badri Sofia'
doc.save(OUT)
print(OUT)
