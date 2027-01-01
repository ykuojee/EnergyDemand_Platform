from pathlib import Path
from PIL import Image, ImageDraw, ImageFont
from docx import Document
from docx.shared import Inches, Pt, RGBColor
from docx.enum.text import WD_ALIGN_PARAGRAPH
from docx.enum.table import WD_TABLE_ALIGNMENT, WD_CELL_VERTICAL_ALIGNMENT
from docx.oxml import OxmlElement
from docx.oxml.ns import qn

ROOT=Path(__file__).resolve().parent
AS=ROOT/'assets'
FONT='/System/Library/Fonts/Supplemental/Arial.ttf'
BOLD='/System/Library/Fonts/Supplemental/Arial Bold.ttf'
def font(size,bold=False): return ImageFont.truetype(BOLD if bold else FONT,size)
def rect(draw,box,fill,outline='#cbd5e1'): draw.rounded_rectangle(box, radius=14, fill=fill, outline=outline, width=2)
def centered(draw,box,text,size=25,bold=False,fill='#142638'):
    f=font(size,bold); x=(box[0]+box[2])/2; y=(box[1]+box[3])/2
    draw.multiline_text((x,y),text,font=f,fill=fill,anchor='mm',align='center',spacing=7)
def arrow(draw,x1,y1,x2,y2):
    draw.line((x1,y1,x2,y2),fill='#386079',width=5)
    draw.polygon([(x2,y2),(x2-13,y2-8),(x2-13,y2+8)],fill='#386079')
# Diagram: data architecture, not a screenshot.
im=Image.new('RGB',(1700,700),'white'); d=ImageDraw.Draw(im)
d.text((40,25),'Architecture Lambda et médaillon',font=font(36,True),fill='#172b40')
boxes=[(40,145,250,245),(310,100,540,200),(310,260,540,360),(610,170,835,270),(900,170,1125,270),(1190,170,1415,270)]
labels=['Elexon\nAPI ATL','Batch\ncollecte REST','Flux\nNiFi → Kafka','Bronze\nbrut + preuves','Silver\nqualité + clés','Gold\nagrégats']
for box,label in zip(boxes,labels): rect(d,box,'#e9f3f8'); centered(d,box,label,24,True)
arrow(d,250,190,310,150); arrow(d,250,200,310,310); arrow(d,540,150,610,200); arrow(d,540,310,610,240); arrow(d,835,220,900,220); arrow(d,1125,220,1190,220)
for box,label in [((530,450,825,550),'PostgreSQL\nfaits + cube'),((880,450,1175,550),'Spark MLlib\nMLflow'),((1230,450,1545,550),'API · Streamlit\nGrafana')]: rect(d,box,'#f0f4f8'); centered(d,box,label,24,True)
d.line((1012,270,1012,405,675,405,675,450),fill='#386079',width=5); arrow(d,825,500,880,500)
d.line((675,550,675,590,1385,590,1385,550),fill='#386079',width=5); d.polygon([(1385,550),(1377,563),(1393,563)],fill='#386079')
d.text((45,625),'Chemins batch et flux réconciliés ; exécutions locales bornées.',font=font(24),fill='#495c6a')
im.save(AS/'architecture.png')
# ML comparison visual: exact recorded validation metrics.
im=Image.new('RGB',(1500,620),'white'); d=ImageDraw.Draw(im)
d.text((55,35),'MAE pondérée des validations en 2025',font=font(34,True),fill='#172b40')
for i,(label,val,color) in enumerate([('Baseline',3033.84,'#3679a2'),('Régression linéaire',3038.33,'#6b9fbb'),('Forêt aléatoire',3079.85,'#a3bfcd')]):
    y=140+i*130; d.text((55,y+21),label,font=font(28),fill='#243746'); rect(d,(400,y,400+int(val/3500*900),y+72),color,color); d.text((420+int(val/3500*900),y+17),f'{val:,.2f} MW'.replace(',', ' '),font=font(28,True),fill='#243746')
d.text((55,555),'Trois fenêtres chronologiques, pondérées par le nombre d’exemples.',font=font(23),fill='#495c6a'); im.save(AS/'ml_validation.png')
# Chronology.
im=Image.new('RGB',(1500,350),'white'); d=ImageDraw.Draw(im)
d.text((40,25),'Évaluation chronologique',font=font(34,True),fill='#172b40')
for box,label,col in [((40,120,380,210),'Avril – juin\nValidation 1','#dbeef7'),((400,120,740,210),'Juillet – septembre\nValidation 2','#cce5f1'),((760,120,1020,210),'Octobre\nValidation 3','#b7d9e9'),((1040,120,1460,210),'Novembre – décembre\nTest final','#8bbfd7')]: rect(d,box,col); centered(d,box,label,23,True)
d.text((40,255),'Origines et cibles séparées dans le temps ; mêmes exemples pour les comparaisons.',font=font(23),fill='#495c6a'); im.save(AS/'chronologie.png')

doc=Document(); sec=doc.sections[0]; sec.page_width=Inches(8.5); sec.page_height=Inches(11); sec.top_margin=Inches(.72); sec.bottom_margin=Inches(.7); sec.left_margin=Inches(.85); sec.right_margin=Inches(.85)
styles=doc.styles
styles['Normal'].font.name='Arial'; styles['Normal'].font.size=Pt(10.5); styles['Normal'].font.color.rgb=RGBColor.from_string('17212A')
styles['Subtitle'].font.color.rgb=RGBColor(0,0,0)
title_ppr=styles['Title']._element.get_or_add_pPr()
for border in title_ppr.findall(qn('w:pBdr')): title_ppr.remove(border)
styles['Normal'].paragraph_format.space_after=Pt(7); styles['Normal'].paragraph_format.line_spacing=1.12
for name,size in [('Title',27),('Heading 1',17),('Heading 2',12)]:
 s=styles[name]; s.font.name='Arial'; s.font.size=Pt(size); s.font.bold=True; s.font.color.rgb=RGBColor(0,0,0); s.paragraph_format.space_before=Pt(6); s.paragraph_format.space_after=Pt(8)
footer=sec.footer.paragraphs[0]; footer.alignment=WD_ALIGN_PARAGRAPH.RIGHT
r=footer.add_run('Energy Demand Forecasting Platform  |  '); r.font.size=Pt(8); r.font.color.rgb=RGBColor.from_string('64748B')
fld=OxmlElement('w:fldSimple'); fld.set(qn('w:instr'),'PAGE'); footer._p.append(fld)

def page(title):
 doc.add_page_break(); doc.add_heading(title,0 if False else 1)
def p(text): doc.add_paragraph(text)
def h(text): doc.add_heading(text,2)
def bullet(text): doc.add_paragraph(text,style='List Bullet')
def image_file(name,width=6.3,caption=''):
 q=doc.add_paragraph(); q.alignment=WD_ALIGN_PARAGRAPH.CENTER; q.add_run().add_picture(str(AS/name),width=Inches(width))
 if caption:
  c=doc.add_paragraph(caption); c.alignment=WD_ALIGN_PARAGRAPH.CENTER
  for r in c.runs: r.italic=True; r.font.size=Pt(8.5); r.font.color.rgb=RGBColor.from_string('536779')
def table(headers,rows,widths=None):
 t=doc.add_table(rows=1, cols=len(headers)); t.alignment=WD_TABLE_ALIGNMENT.CENTER; t.autofit=False
 t.style='Table Grid'
 for i,v in enumerate(headers):
  c=t.rows[0].cells[i]; c.text=v; c.vertical_alignment=WD_CELL_VERTICAL_ALIGNMENT.CENTER
  tcPr=c._tc.get_or_add_tcPr(); shd=OxmlElement('w:shd'); shd.set(qn('w:fill'),'DCEAF2'); tcPr.append(shd)
  for rr in c.paragraphs[0].runs: rr.bold=True; rr.font.size=Pt(9)
 for row in rows:
  cs=t.add_row().cells
  for i,v in enumerate(row):
   cs[i].text=str(v); cs[i].vertical_alignment=WD_CELL_VERTICAL_ALIGNMENT.CENTER
   for para in cs[i].paragraphs:
    para.paragraph_format.space_after=Pt(3); para.paragraph_format.space_before=Pt(3)
    for rr in para.runs: rr.font.size=Pt(9)
 if widths:
  for row in t.rows:
   for i,w in enumerate(widths): row.cells[i].width=Inches(w)
 doc.add_paragraph().paragraph_format.space_after=Pt(0)

# 1 cover
for _ in range(3): doc.add_paragraph('')
q=doc.add_paragraph('RAPPORT TECHNIQUE',style='Subtitle'); q.alignment=WD_ALIGN_PARAGRAPH.CENTER
q=doc.add_paragraph('Energy Demand\nForecasting Platform',style='Title'); q.alignment=WD_ALIGN_PARAGRAPH.CENTER
q=doc.add_paragraph('Plateforme décisionnelle de suivi et de prévision\nde la demande électrique en Grande-Bretagne'); q.alignment=WD_ALIGN_PARAGRAPH.CENTER
for _ in range(3): doc.add_paragraph('')
q=doc.add_paragraph('Projet Processus Décisionnel Big Data'); q.alignment=WD_ALIGN_PARAGRAPH.CENTER
q=doc.add_paragraph('Daouki Aymane  ·  Nassim Niema  ·  Badri Sofia'); q.alignment=WD_ALIGN_PARAGRAPH.CENTER
q=doc.add_paragraph('26 décembre 2026'); q.alignment=WD_ALIGN_PARAGRAPH.CENTER

page('Sommaire et résumé')
p('Ce rapport décrit une plateforme décisionnelle consacrée à la demande électrique de Grande-Bretagne. Elle collecte des observations Elexon, les prépare selon une architecture médaillon, les rend explorables et évalue des modèles de prévision à horizon de 24 heures.')
p('L’historique 2025 chargé dans l’entrepôt comprend 17 491 demi-heures sur 17 520 attendues. Un parcours Delta et un cube analytique ont été vérifiés localement ; les expériences MLflow comparent deux modèles à une baseline sur des fenêtres chronologiques.')
h('Plan du rapport')
table(['Pages','Contenu'], [('3–4','Problématique métier et données Elexon'),('5–9','Architecture, ingestion, qualité et lakehouse'),('10–13','Entrepôt, cube, apprentissage et orchestration'),('14–16','Interfaces, supervision et catalogue'),('17–20','Validation, gouvernance, démonstration et références')],[.9,5.8])

page('1  Problématique métier')
p('L’électricité doit être produite et acheminée en quantité suffisante à chaque instant. La demande varie selon l’heure, les jours de semaine, les saisons et les comportements de consommation. Une connaissance tardive ou incomplète de ces variations rend plus difficile l’anticipation des périodes de forte charge.')
p('La question métier du projet est la suivante : comment suivre la demande électrique observée en Grande-Bretagne et fournir une estimation à 24 heures pour aider à anticiper les variations de charge ? Le système s’adresse à un utilisateur qui souhaite comprendre les niveaux récents, explorer l’historique et comparer une prévision à une référence simple.')
h('Décisions et indicateurs')
bullet('Identifier les heures et périodes présentant une demande moyenne ou maximale élevée.')
bullet('Comparer les mois et les profils horaires à partir des observations effectivement présentes.')
bullet('Mesurer la fraîcheur et la couverture avant d’interpréter un indicateur.')
bullet('Évaluer une prévision avec une erreur exprimée en MW et une baseline explicite.')
p('La plateforme traite la charge totale observée : il ne s’agit ni de la consommation individuelle d’un foyer ni d’une mesure directe de facture électrique.')

page('2  Données et source Elexon')
p('La source choisie est Elexon, via l’API publique BMRS. Le jeu ATL correspond à la charge totale réelle. Le collecteur interroge l’endpoint suivant avec des bornes de date :')
q=doc.add_paragraph('GET https://data.elexon.co.uk/bmrs/api/v1/demand/actual/total'); q.runs[0].bold=True; q.runs[0].font.size=Pt(9)
p('Dans la réponse, startTime désigne le début de l’intervalle, publishTime la publication, settlementDate et settlementPeriod le calendrier de règlement, et quantity la charge interprétée en mégawatts. Les timestamps sont normalisés en UTC ; le calendrier d’analyse utilise Europe/London.')
table(['Champ source','Interprétation'], [('startTime','Début de l’intervalle'),('publishTime','Date de publication lorsque fournie'),('settlementDate / Period','Date et numéro de demi-heure locale'),('quantity','Demande observée en MW')],[2.3,4.4])
p('L’API peut renvoyer des révisions et des valeurs sur les bornes des fenêtres. Les réponses brutes sont donc conservées et les observations sont dédupliquées à l’étape Silver. Le code de zone ne figure pas dans chaque ligne de la réponse utilisée.')

page('3  Architecture générale')
p('Nous retenons une architecture Lambda : le chemin batch charge l’historique, tandis que le chemin de flux traite des observations obtenues par polling. Les données sont réconciliées avant leur exploitation. Cette séparation associe une reprise historique à une circulation plus fréquente des nouvelles réponses.')
image_file('architecture.png',6.7,'Figure 1 — Composants et circulation des données dans le projet.')
p('Le médaillon distingue les données brutes en Bronze, les observations normalisées en Silver et les agrégats métier en Gold. MinIO héberge les objets et les tables Delta ; PostgreSQL expose les faits et le cube ; l’API alimente Streamlit et Grafana lit l’entrepôt pour ses indicateurs.')
p('Airflow orchestre des tâches finies. MLflow conserve les paramètres, les métriques et les artefacts d’entraînement. Les processus de streaming ont leur propre cycle de vie et leurs propres checkpoints.')

p('La pile locale associe Python, NiFi et Kafka à Spark, Delta Lake, MinIO et PostgreSQL. Airflow, MLflow, FastAPI, Streamlit et Grafana complètent le parcours ; les versions utilisées sont précisées dans la documentation du dépôt.')

page('4  Ingestion historique batch')
p('Le collecteur batch parcourt l’intervalle demandé par fenêtres d’au plus sept jours. Pour chaque fenêtre, il appelle Elexon, vérifie la structure générale de la réponse, conserve les octets reçus et calcule une empreinte. Un manifest décrit la fenêtre, le nombre de lignes et la localisation du fichier brut.')
p('Un checkpoint permet de reprendre une collecte interrompue sans réinterroger les fenêtres déjà enregistrées. La publication vers MinIO suit une logique de conservation immuable : les objets et leurs manifests permettent d’identifier les entrées réellement utilisées.')
h('Historique collecté')
p('Pour la période UTC du 1er janvier 2025 inclus au 1er janvier 2026 exclu, PostgreSQL contient 17 491 observations pour 17 520 créneaux attendus, soit 99,83 % de couverture. Les 29 créneaux absents ne sont pas remplis artificiellement.')
p('Les nombres de lignes dans les réponses brutes ne sont pas directement additionnables pour obtenir le nombre d’observations uniques : les fenêtres peuvent se chevaucher et une même période peut apparaître dans plusieurs publications. La déduplication est effectuée sur la clé métier en Silver.')

page('5  Ingestion des flux')
p('Le chemin de flux utilise Apache NiFi pour interroger périodiquement l’API Elexon et publier la réponse dans Kafka. Un pont Python valide l’enveloppe, archive la réponse complète dans MinIO et convertit les observations vers le format attendu par le traitement de flux.')
p('Spark Structured Streaming consomme les messages, distingue les données réelles des replays et produit des éléments de staging accompagnés de marqueurs de commit. La réconciliation ne retient que les lots réels confirmés ; les données de test ne doivent pas alimenter les indicateurs métier.')
h('Essai sur une réponse réelle')
p('Lors de l’essai documenté du 20 décembre 2026, une réponse contenant 71 observations Elexon a été comparée aux 71 messages convertis. Ces observations ont ensuite été retrouvées parmi les enregistrements valides d’un lot Spark confirmé.')
p('Les offsets Kafka et les checkpoints servent à reprendre les traitements. Le polling et ce test local ne constituent pas une connexion IRIS ni une preuve de traitement exactly-once de bout en bout. Les corrections tardives restent prises en compte par le chemin de réconciliation batch.')

p('Bronze conserve les réponses batch, messages bruts et réponses NiFi avec manifests et empreintes. La capture Delta de l’essai comprenait 1 432 objets ou preuves, dont 55 manifests : ces objets ne sont pas des observations uniques.')

page('6  Silver et contrôles qualité')
p('Silver normalise les champs, vérifie le calendrier de règlement et conserve une observation par clé ATL et instant UTC. Les dates et les périodes sont contrôlées en heure de Londres ; les jours de changement d’heure comportent 46 ou 50 demi-heures. La clé UTC distingue les deux heures locales répétées en automne.')
p('Les valeurs obligatoires absentes, les heures incohérentes, les demandes négatives ou non finies sont orientées vers la quarantaine. Lorsque plusieurs révisions existent pour une clé, la publication la plus récente est retenue ; un départage déterministe utilise ensuite l’empreinte et l’ingestion.')
h('Contrôle Great Expectations')
p('Avant la publication Silver Delta, neuf contrôles portent notamment sur la présence des champs, les bornes de la demande, l’unicité et l’exclusion des données simulées. Le manifest final est publié après validation et relecture des tables.')
p('Le snapshot Delta validé sur l’historique élargi contient 17 721 observations et aucune ligne mise en quarantaine. Il concorde ligne à ligne avec le snapshot Parquet de référence. Les contrôles techniques ne remplacent pas une validation métier de toutes les valeurs atypiques.')

page('7  Gold et indicateurs métier')
p('La couche Gold transforme les observations canoniques en indicateurs par heure, jour et semaine. Les heures sont identifiées en UTC, tandis que les journées et les semaines utilisent le calendrier de Londres. Cette distinction évite de confondre les heures locales répétées.')
p('Les mesures comprennent le nombre de demi-heures observées, la moyenne, le minimum, le maximum, la couverture et une estimation d’énergie. Pour les observations disponibles, l’énergie est obtenue en multipliant chaque valeur de puissance par une demi-heure puis en additionnant les résultats.')
table(['Mesure','Calcul / usage'], [('Demande moyenne','Moyenne des observations valides en MW'),('Pic de demande','Maximum observé et instant correspondant'),('Couverture','Créneaux observés / créneaux attendus'),('Énergie estimée','Somme des MW observés × 0,5 h, en MWh')],[2.4,4.3])
p('Sur le parcours Delta validé localement, Gold a produit 8 908 agrégats horaires, 375 journaliers et 56 hebdomadaires. Les 375 journées ont également concordé avec les vues PostgreSQL après chargement.')

page('8  Entrepôt et cube décisionnel')
p('PostgreSQL sert de couche de restitution. La table de faits relie chaque observation à des dimensions de date, d’heure et de source. La clé métier combine le jeu ATL et l’instant UTC ; les chargements sont transactionnels et évitent de remplacer une révision plus récente par une ancienne.')
p('Le cube relationnel utilise des GROUPING SETS pour proposer 13 niveaux temporels, notamment année, mois, date, jour de semaine et heure locale. Il calcule les moyennes directement sur les observations, afin de ne pas moyenner sans pondération des groupes de tailles différentes.')
image_file('streamlit_cube.png',6.4,'Figure 2 — Onglet Decision Cube de l’interface Streamlit, capture du projet.')
p('Une comparaison indépendante a vérifié les six mesures de 12 258 groupes à partir des 17 721 faits alors présents. Les valeurs manquantes ne sont pas imputées dans les mesures du cube.')

page('9  Préparation de la prévision')
p('La question prédictive consiste à estimer la demande à un instant cible à partir d’une origine située 24 heures auparavant. La variable de référence est la demande observée 48 heures avant la cible ; des variables de calendrier décrivent l’heure, la minute et le jour de semaine en heure de Londres.')
p('La baseline reprend cette demande passée. Deux candidats Spark MLlib sont entraînés : une régression linéaire et une forêt aléatoire. Les comparaisons utilisent les mêmes exemples, ce qui évite d’attribuer à un modèle un avantage lié à une sélection différente des observations.')
h('Construction des exemples')
bullet('Joindre la cible et la valeur passée sur des timestamps exacts.')
bullet('Exclure les exemples dont la valeur passée est manquante ou publiée après l’origine.')
bullet('Respecter l’ordre chronologique et vérifier la disponibilité des cibles d’entraînement.')
bullet('Mesurer l’erreur absolue moyenne et l’erreur quadratique moyenne, en MW.')
p('Les données utilisées correspondent au snapshot des dernières révisions chargées. Le protocole est rétrospectif : il ne reconstitue pas intégralement les versions disponibles à chaque origine historique.')

page('10  Résultats du modèle')
p('Le backtest multi-saisons utilise les observations de 2025, trois fenêtres de validation chronologiques et une période finale distincte. La sélection entre les deux candidats MLlib se fait à partir de la MAE de validation pondérée par le nombre d’exemples.')
image_file('chronologie.png',6.6,'Figure 3 — Découpage temporel du backtest.')
image_file('ml_validation.png',6.5,'Figure 4 — MAE pondérée observée sur les trois validations.')
p('La baseline obtient 3 033,84 MW de MAE pondérée, contre 3 038,33 MW pour la régression et 3 079,85 MW pour la forêt. La baseline reste donc légèrement meilleure sur cette validation globale.')
p('La régression, choisie parmi les candidats MLlib, atteint 2 952,09 MW sur 2 874 exemples finaux, contre 3 067,43 MW pour la baseline. Le modèle et la métrique finale ont été rechargés et recalculés ; aucun modèle n’a été promu.')

page('11  Orchestration et suivi MLflow')
p('Airflow organise des tâches finies sous forme de DAG. Le DAG manuel energy_full_manual enchaîne le parcours Delta, le chargement PostgreSQL, les contrôles puis le backtest MLflow. Un essai ponctuel a validé cette chaîne sur les paramètres documentés du DAG.')
p('MLflow enregistre les dates de séparation, les paramètres du modèle, les métriques par fenêtre, les empreintes des données et du code, ainsi que l’artefact Spark sérialisé. Ces éléments permettent d’identifier le jeu d’observations utilisé et de vérifier un résultat sur les mêmes entrées.')
h('Traçabilité d’une expérience')
bullet('Run multi-saisons : 5ce28cb9ba354138825e1e788d349a7b.')
bullet('Sélection : comparaison des candidats MLlib sur la validation ; baseline rapportée séparément.')
bullet('Vérification : téléchargement du modèle et recalcul des métriques sur la période finale.')
p('Le DAG est manuel et en pause dans la configuration documentée. Le démarrage de NiFi, les processus de streaming et la publication de prévisions ne sont pas automatiquement inclus dans cet essai.')

page('12  Dashboard métier')
p('L’application Streamlit permet de consulter les observations, les indicateurs de la période, les analyses historiques, le cube, le catalogue, le suivi et les prévisions publiées. Les dates sont interprétées selon le calendrier de Londres et la fraîcheur de la dernière observation est signalée.')
image_file('streamlit_overview.png',6.4,'Figure 5 — Vue générale Streamlit sur les données présentes lors de la capture.')
p('La courbe réindexe les demi-heures uniquement pour afficher les trous : elle ne crée pas de valeurs de demande. Les indicateurs de couverture sont calculés à partir des intervalles attendus et réellement disponibles. Les captures représentent un état daté de la plateforme.')
p('Le dashboard interroge l’API FastAPI en lecture seule. Les prévisions ne sont affichées que lorsqu’elles existent dans la table dédiée ; une expérience MLflow n’est pas présentée comme une prévision opérationnelle.')

page('13  Monitoring opérationnel')
p('Grafana présente des indicateurs de fraîcheur et de couverture de l’entrepôt ainsi que l’historique des chargements. Un second tableau affiche des observations réseau collectées périodiquement et l’état rapporté par le scheduler Airflow lorsque sa réponse de santé est disponible.')
image_file('grafana_services.png',4.4,'Figure 6 — Observations de services dans Grafana, capture du 26 décembre 2026.')
p('Les statuts reflètent l’instant de la mesure. Une connexion TCP acceptée par Kafka ou NiFi indique seulement que le port est joignable. Une mesure absente ou périmée est indiquée comme inconnue ; Spark Streaming reste inconnu en l’absence d’un contrôle fiable configuré.')
p('Un arrêt temporaire puis un redémarrage de l’API ont été observés : reachable, unreachable, puis reachable. Le collecteur utilise un compte PostgreSQL dédié à l’insertion et n’accède pas au socket Docker.')

page('14  Catalogue et traçabilité')
p('Le catalogue de métadonnées documente 13 ressources : source Elexon, captures Bronze, snapshots Silver et Gold, faits PostgreSQL, cube, table de prévisions et expériences MLflow. Chaque fiche indique son grain, son emplacement, son rôle et ses relations amont lorsque celles-ci sont connues.')
image_file('streamlit_catalog.png',6.4,'Figure 7 — Catalogue de données dans Streamlit, fiche de la source Elexon.')
p('L’inventaire est versionné avec le projet et accessible par l’API. Ses tests vérifient la structure, l’unicité des identifiants, les références et l’absence de cycles. Les champs PostgreSQL documentés ont été comparés aux colonnes réellement présentes dans information_schema.')
p('Le catalogue est maintenu manuellement. Il décrit les parcours pris en charge et une sélection de champs ; il ne constitue pas une découverte automatique ni un relevé complet du lignage par exécution.')

page('15  Stratégie de validation')
p('La validation combine des tests hors réseau, des tests d’intégration locaux et des contrôles sur données Elexon. Les tests unitaires couvrent les règles de collecte, la normalisation, l’API, le catalogue et les sondes ; les tests Spark et PostgreSQL vérifient des comportements de transformation et de stockage.')
table(['Vérification','Résultat documenté'], [('Tests unitaires','70 réussis'),('Tests PostgreSQL ciblés','7 réussis avec environnement de conformité'),('Silver Delta','17 721 lignes comparées à la référence'),('Cube analytique','12 258 groupes comparés indépendamment'),('Monitoring','Arrêt et reprise de l’API détectés')],[2.6,4.1])
p('Les tests de changement d’heure contrôlent notamment la présence de deux instants UTC distincts pour une heure locale répétée. Les tests de transaction vérifient qu’un échec ne laisse pas des faits partiellement chargés.')
p('Un contrôle de reprise a été effectué dans un scénario ciblé ; les résultats présentés sont ceux des essais effectivement réalisés, et non des objectifs de performance système.')

page('16  Sécurité et gouvernance')
p('Les services de lecture utilisent un rôle PostgreSQL dédié, avec des droits de lecture sur les tables et vues nécessaires. Le collecteur de supervision possède un rôle distinct dont l’écriture est limitée à la table des observations de sondes. Les identifiants sont configurables par variables d’environnement et les valeurs d’exemple sont réservées au développement local.')
p('Les ports des interfaces sont liés à localhost et les volumes conservent les données des services. Les snapshots et manifests apportent une traçabilité des entrées et des transformations ; les contrôles de qualité documentent les règles appliquées avant publication.')
h('Données et RGPD')
p('Le jeu ATL utilisé représente une charge agrégée, et non les mesures nominatives de clients individuels. La gouvernance couvre la documentation des sources, des champs et des usages ainsi que la séparation des accès. Toute extension à des données personnelles demanderait une analyse spécifique des finalités, des droits d’accès et de la conservation.')
p('La présence d’un catalogue et de rôles locaux ne constitue pas, à elle seule, une validation juridique ou une certification de conformité. Les comptes, secrets et configurations doivent être adaptés à l’environnement de déploiement.')

page('17  Démonstration et reproduction')
p('Une démonstration suit le chemin logique de la donnée : identifier l’endpoint Elexon et une réponse conservée ; présenter le parcours Bronze, Silver et Gold ; consulter les faits et le cube ; enfin, afficher les tableaux de bord et une expérience MLflow.')
h('Parcours conseillé')
for line in ['Présenter le problème métier et la signification d’une observation en MW.', 'Montrer la provenance de la source et le rôle des manifests et contrôles qualité.', 'Explorer le cube par mois et par heure dans Streamlit.', 'Ouvrir Grafana et expliquer les observations, leur fraîcheur et leur portée.', 'Comparer les métriques du run MLflow avec la baseline.']: bullet(line)
p('Le dépôt comporte Docker Compose, les scripts de migration, les tests et la documentation des commandes. Les services sont démarrés selon les profils nécessaires ; la collecte et les processus de flux ne sont pas activés simplement parce qu’un dashboard est ouvert.')
p('Les calculs et mesures cités ici correspondent aux snapshots et exécutions documentés dans STATUS.md. Pour reproduire une métrique, il faut conserver les mêmes données, paramètres, versions et bornes temporelles.')

page('18  Conclusion et références')
p('Le projet relie une source publique d’électricité à une chaîne d’ingestion, de stockage, de qualité, d’analyse et d’expérimentation ML. Les résultats 2025 permettent d’illustrer la variation de la demande et de comparer les prévisions à une méthode de référence sur des données réelles.')
p('La valeur décisionnelle provient de la combinaison des mesures métier et de leur contexte : provenance, date, couverture, fraîcheur et protocole d’évaluation. Cette traçabilité permet de distinguer une observation, un agrégat et le résultat rétrospectif d’un modèle.')
h('Sources et documentation')
for x in ['Elexon BMRS — Actual Total Load : https://bmrs.elexon.co.uk/api-documentation/endpoint/demand/actual/total', 'Elexon Developer Portal : https://developer.data.elexon.co.uk/', 'Documentation du projet : docs/data-contract.md, docs/architecture.md, docs/ml.md.', 'Documentation du projet : docs/cube-decisionnel.md, docs/catalogue.md, docs/grafana.md.', 'Suivi des validations et identifiants de snapshots : STATUS.md.']: bullet(x)
p('Rapport préparé pour le projet Processus Décisionnel Big Data — Daouki Aymane, Nassim Niema et Badri Sofia.')

doc.core_properties.title='Energy Demand Forecasting Platform — Rapport technique'
doc.core_properties.subject='Projet Processus Décisionnel Big Data'
doc.core_properties.author='Daouki Aymane, Nassim Niema, Badri Sofia'
doc.save(ROOT/'Rapport_Energy_Demand.docx')
