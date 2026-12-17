[English](../README.md) · [Français](README.fr.md) · **العربية** · [Español](README.es.md) · [简体中文](README.zh-CN.md)

<div dir="rtl" lang="ar">

<h1 align="center"><img src="assets/banner.svg" width="100%" alt="Open Runs"></h1>

<p align="center" dir="ltr">
  <a href="https://github.com/b4d5hub/open-runs/actions/workflows/collector.yml"><img src="https://github.com/b4d5hub/open-runs/actions/workflows/collector.yml/badge.svg?branch=main" height="28" alt="Collector CI"></a>
  <a href="../LICENSE"><img src="assets/badges/license.svg" alt="MIT"></a>
  <a href="../ingestion/README.md"><img src="assets/badges/python.svg" alt="Python 3.10+"></a>
  <a href="../ingestion/compose.kafka.yml"><img src="assets/badges/kafka.svg" alt="Kafka"></a>
  <a href="../analytics/README.md"><img src="assets/badges/spark.svg" alt="Spark"></a>
  <a href="../orchestration/README.md"><img src="assets/badges/airflow.svg" alt="Airflow"></a>
  <a href="../dashboard/README.md"><img src="assets/badges/grafana.svg" alt="Grafana"></a>
  <a href="../docker-compose.yml"><img src="assets/badges/docker.svg" alt="Docker"></a>
</p>

**تحليل بيانات GitHub Actions**

تتيح لك المنصة متابعة موثوقية مسارات العمل في GitHub Actions لمستودع واحد على GitHub.com في كل مرة. يمكنك عبر Grafana مقارنة نسب النجاح ومدد التنفيذ، وتحديد المهام التي تفشل وتنجح عند تشغيلها على النسخة نفسها من الشيفرة، ومتابعة وتيرة النشر وتوقعات فشل عمليات البناء.

تستخدم المنصة مستودع [freeCodeCamp/freeCodeCamp](https://github.com/freeCodeCamp/freeCodeCamp) افتراضيًا. لتحليل مشروع آخر، حدّد اسم مالك المستودع واسم المستودع في ملف `.env`. يجب أن تتوفر عمليات تشغيل في GitHub Actions يمكن قراءتها ضمن فترة جمع البيانات. بيانات GitHub Deployments اختيارية.

## البدء السريع

استخدم Docker مع Compose v2 وحاويات Linux. إذا كنت تستخدم Windows، فنوصي بجهاز ذاكرته 16 غيغابايت، يتاح منها ما لا يقل عن 8 غيغابايت لتطبيق Docker Desktop عبر WSL2. نفّذ الأوامر من المجلد الرئيسي للمشروع.

### 1. اختيار المستودع

انسخ ملف `.env.example` إلى `.env` مرة واحدة. إذا كان لديك ملف إعدادات سابق، فاحتفظ به.

<div dir="ltr">

```powershell
if (-not (Test-Path .env)) { Copy-Item .env.example .env }
```

</div>

على Linux أو macOS، نفّذ الأمر `cp -n .env.example .env`. لتحليل مستودع [pallets/flask](https://github.com/pallets/flask) مثلًا، عدّل الأسطر التالية في ملف `.env`.

<div dir="ltr">

```dotenv
GITHUB_OWNER=pallets
GITHUB_REPO=flask
DEFAULT_BRANCH=main
```

</div>

ضع في `GITHUB_TOKEN` رمز وصول يملك صلاحية قراءة بيانات Actions وDeployments في المستودع المختار. إذا كان المستودع خاصًا، فتأكد من أن الرمز يتيح الوصول إليه. قبل التشغيل، استبدل كلمات المرور الواردة في المثال وعيّن قيمة عشوائية للمفتاح `AIRFLOW_SECRET_KEY`. يمكنك توليد المفتاح باستخدام الأمر `python -c "import secrets; print(secrets.token_hex(32))"`. حافظ على سرية ملف `.env`.

| الإعداد الاختياري | القيمة الافتراضية | الوظيفة |
| --- | --- | --- |
| `BACKFILL_MONTHS` | `2` | عدد الأشهر التقويمية التي يشملها أول جمع مباشر للبيانات السابقة |
| `POLL_INTERVAL_SECONDS` | `300` | الفاصل بالثواني بين دورتين متتاليتين لجمع البيانات |
| `DEFAULT_BRANCH` | `main` | الفرع الذي يعامله النموذج بوصفه الفرع الافتراضي. تشمل عملية الجمع جميع الفروع. |
| `ML_WORKFLOW` | فارغ | يختار النموذج مسار العمل الذي يضم أكبر مجموع من عمليات التشغيل الناجحة والفاشلة. يمكنك اختيار مسار آخر بكتابة اسمه بدقة. |
| `PRODUCTION_ENVIRONMENTS` | `production,prod` | أسماء إضافية لبيئات الإنتاج دون تمييز بين الأحرف الكبيرة والصغيرة. تراعي المنصة أيضًا علامة الإنتاج في GitHub والبادئة `prd-`. |

### 2. بدء جمع البيانات

<div dir="ltr">

```sh
docker compose config --quiet
docker compose up -d --build
docker compose ps -a
docker compose logs -f github-collector
```

</div>

عند البناء لأول مرة، ينزّل Docker المكتبات التي يحتاج إليها Spark. يُفترض أن تنتهي خدمات التهيئة `kafka-volume-init` و`kafka-topics-init` و`pipeline-image` و`airflow-init` بالرمز 0. انتظر حتى يؤكد سجلّ جامع البيانات حفظ نقطة استئناف لمسارات العمل. اضغط على Ctrl+C للخروج من عرض السجلات.

تحقّق من موضوع `builds` في [Kafka UI](http://localhost:8085)، وابحث عن ملفات Parquet في المسار `cicd-lakehouse/bronze/builds/` داخل [MinIO](http://localhost:9101). إذا لم تصل بيانات البناء، فتحقّق من اسم المالك واسم المستودع وصلاحيات رمز الوصول وتواريخ أحدث عمليات التشغيل في Actions. إذا ظهرت البيانات في Kafka ولم تظهر في MinIO، فنفّذ `docker compose logs bronze-stream`.

### 3. عرض البيانات في Grafana

1. سجّل الدخول إلى [Airflow](http://localhost:8081) باستخدام بيانات حساب المسؤول الموجودة في `.env`.
2. فعّل `cicd_daily_pipeline` وشغّله، ثم انتظر نجاح مهمة `export_postgres`. استغرق التشغيل الأول على جهاز الفريق نحو 15 إلى 20 دقيقة.
3. فعّل `cicd_weekly_ml_retrain` لتحديث التوقعات مع تراكم بيانات جديدة.
4. افتح [Grafana](http://localhost:3000) واختر **Open Runs**. حدّد مسار عمل وفترة زمنية تشمل بياناتك. تظهر تسميات لوحة المتابعة باللغة الفرنسية.

تقرأ طبقة Bronze البيانات من Kafka كل عشر ثوانٍ. ويحدّث مسار Airflow اليومي بيانات لوحة المتابعة عند الساعة 02:00 بالتوقيت العالمي المنسق (UTC). يمكنك تشغيله يدويًا لتحديث البيانات قبل ذلك.

### الانتقال إلى مستودع آخر

انتظر حتى تنتهي مهام Airflow الجارية، ثم نفّذ `docker compose down` **قبل** تعديل ملف `.env`. غيّر اسم المالك واسم المستودع ورمز الوصول والإعدادات الاختيارية، ثم كرّر الخطوتين 2 و3. للعودة إلى مجموعة بيانات سابقة، اكتب الأسماء بالطريقة نفسها تمامًا مع مراعاة الأحرف الكبيرة والصغيرة.

يفصل إعداد Compose في المجلد الرئيسي بين المستودعات في تخزين بيانات Kafka وMinIO وPostgreSQL وGrafana وسجلات Airflow ونقاط استئناف جمع البيانات. تشترك الخدمات في المنافذ المحلية وشبكة Docker، لذا شغّل نسخة واحدة فقط من المنصة في كل مرة. تستخدم الإصدارات السابقة والوحدات التي تعمل بصورة مستقلة أسماء تخزين مختلفة. تبقى بياناتها في مكانها وتبدأ النسخة الجديدة بجمع البيانات من جديد. لا تستخدم `docker compose down -v` إلا إذا كنت تريد حذف وحدات التخزين.

## فهم النتائج

- **نسبة نجاح البناء** — تُحسب بقسمة عدد المحاولات الناجحة على مجموع المحاولات الناجحة والفاشلة. تُستبعد العمليات الملغاة أو التي جرى تخطيها. يُستخدم وقت آخر تحديث لتقدير مدة البناء، وتُستبعد المدد التي تتجاوز 24 ساعة.
- **المهام غير المستقرة** — يشمل التحليل مهام GitHub Actions على مستوى المهمة كاملة، لا على مستوى كل اختبار منفرد. يُعدّ الفشل علامة على عدم الاستقرار إذا نجحت المهمة نفسها أيضًا على التعديل البرمجي نفسه (commit). تُصنّف المهمة على أنها غير مستقرة إذا بلغ عدد مرات تشغيلها المحتسبة 20 على الأقل وتجاوزت درجة عدم الاستقرار 5٪.
- **وتيرة النشر** — تعتمد على عمليات النشر الناجحة في بيئة الإنتاج. يُقدّر زمن وصول التغيير إلى الإنتاج بالفترة بين أول تشغيل للتكامل المستمر على النسخة التي تحمل معرّف SHA نفسه ونجاح النشر. لا تتوفر الوتيرة عند غياب عمليات النشر، ويتعذّر تقدير الزمن عند غياب تعديل مطابق. لا تتوفر بيانات الحوادث واستعادة الخدمة.
- **توقّع الفشل** — تقارن المنصة بين الانحدار اللوجستي والغابة العشوائية. تُستخدم أقدم 80٪ من عمليات التشغيل للتدريب وأحدث 20٪ للتقييم. يتطلب التدريب 50 عملية تشغيل مؤهلة على الأقل، مع وجود حالات نجاح وفشل في كلتا المجموعتين. عند تخطّي التدريب، لا تصدر توقعات جديدة.
- **التنبيه** — يشمل جميع مسارات العمل والفروع. يقارن نسبة النجاح خلال آخر 24 ساعة من البيانات المؤهلة بعتبة 80٪، بصرف النظر عن مسار العمل المحدّد في لوحة المتابعة.

### مجموعة البيانات المرجعية

ضمّت عيّنة الفريق من مستودع freeCodeCamp، من 17 سبتمبر إلى 17 نوفمبر 2026، ما مجموعه 5,857 محاولة ناجحة و808 محاولات فاشلة، بنسبة نجاح بلغت 87.9٪. تجاوزت مهمة واحدة عتبة عدم الاستقرار، وهي `Check PR Template`. سجّل الفريق متوسط 2.67 عملية نشر في الإنتاج يوميًا، وقدّر وسيط زمن وصول التغيير إلى الإنتاج بنحو 3.8 ساعات. بلغت المساحة تحت المنحنى (AUC) لنموذج الغابة العشوائية 0.704. تخصّ هذه الأرقام تلك العيّنة التاريخية وحدها.

لإعادة تشغيل بيانات أرشيف الفريق، استخدم مساحة تخزين فارغة خاصة بمستودع freeCodeCamp. في الخطوة 2، ابدأ بالأمر `docker compose up -d --build --scale github-collector=0`. يُوزّع ملف ZIP بشكل منفصل. نفّذ الأمرين التاليين مرة واحدة في بيئة افتراضية تستخدم Python 3.10 أو إصدارًا أحدث، ثم انتقل إلى الخطوة 3.

<div dir="ltr">

```sh
python -m pip install -r ingestion/requirements.txt
python ingestion/history/kafka_history.py replay ingestion/history/github-actions-history.zip
```

</div>

يحتوي الأرشيف الأصلي على 7,441 عملية بناء و22,747 مهمة و306 عمليات نشر.

## بنية المنصة

<div dir="ltr">

```text
GitHub Actions and Deployments
  -> Python collector -> Kafka (builds, tests, deployments)
  -> Spark Structured Streaming -> MinIO Bronze (raw Parquet)
  -> Spark -> MinIO Silver (deduplicated Hudi tables)
  -> Spark SQL and MLlib -> MinIO Gold (metrics and predictions)
  -> PostgreSQL -> Grafana
```

</div>

يجمع برنامج Python البيانات ويرسلها إلى Kafka. تحفظ طبقة Bronze البيانات الخام بصيغة Parquet، وتزيل طبقة Silver التكرارات في جداول Hudi، ثم تحسب طبقة Gold المؤشرات والتوقعات. ينسّق Airflow أعمال طبقتَي Silver وGold وعمليات التحقق والتصدير. يستخدم Kafka المنفذ المحلي 9092، وMinIO المنفذ 9100، وPostgreSQL المنفذ 5432. لإيقاف المنصة مع الاحتفاظ بالبيانات، نفّذ `docker compose down`.

| الوحدة | عضو الفريق الأصلي | المسؤولية |
| --- | --- | --- |
| [جمع البيانات](../ingestion/README.md) | Badr Eddine OUAJIH | واجهة GitHub البرمجية وKafka |
| [تخزين البيانات](../lakehouse/README.md) | Mohamed OUABEN | MinIO وطبقتا Bronze وSilver |
| [التحليلات](../analytics/README.md) | Kamal ZAITAR | مؤشرات Gold وDORA ومكتبة MLlib |
| [تنسيق المهام](../orchestration/README.md) و[لوحة المتابعة](../dashboard/README.md) | Youssef Alahyane | Compose وAirflow وPostgreSQL وGrafana |

## المساهمة والترخيص

راجع [دليل المساهمة](../CONTRIBUTING.md) لمعرفة كيفية تشغيل الاختبارات محليًا وتقديم طلبات الدمج. الشيفرة المصدرية متاحة بموجب [رخصة MIT](../LICENSE).

</div>
