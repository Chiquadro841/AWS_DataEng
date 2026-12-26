# AWS_DataEng

Esempio di come costruire due Pipeline in parallelo con Glue ETL (una per dataset su Bitcoin e una su Monero), da file situati in bucket S3 , e dopo pulizia (T1) e trasformazione (T2) fare il load su Redshift e poter eventualmente chiamare Api per avere i dati in locale per fare analisi. <br>
Nel caso di errori cè l'indirizzamento automatico a Fail.

![stepfunctions_graph](stepfunctions_graph.png)


