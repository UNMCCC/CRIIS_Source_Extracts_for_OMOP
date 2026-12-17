/*
This is a skeleton template for the radonc extract
It is the beginning of the template, need actual query


The TNM Staging System is the global standard med code
used to describe the extent and spread of cancer.
It breaks down staging into three core metrics:
- T (Tumor): Describes the size of the original (primary) tumor and whether it
has grown into nearby tissues. It is scored from T0 (no evidence of tumor)
to T1-T4 (based on increasing size or depth of invasion).
- N (Nodes): Describes whether the cancer has spread to nearby lymph nodes.
It is scored from N0 (no lymph node involvement) to N1-N3 (based on the number
or location of affected lymph nodes).
- M (Metastasis): Describes whether the cancer has spread (metastasized) to
distant parts of the body. It is scored as either M0 (has not spread)
or M1 (has spread).

TNM combines these three scores (e.g., T2 N1 M0) to determine the overall
numerical Stage (I through IV), which guides treatment options and prognosis.
*/

SET NOCOUNT ON;
DECLARE @IncDate VARCHAR(8);
SET @IncDate = CONVERT(VARCHAR(8),DateAdd(month, -2, GETDATE()),112);
DECLARE @AllDates VARCHAR(8);
SET @AllDates = '20150101';
DECLARE @fromDate VARCHAR(8);
SET @fromDate =
   CASE $(isInc)
     WHEN 'Y' THEN  @IncDate
     WHEN 'N' THEN  @AllDates
   END

SELECT 'IDENTITY_CONTEXT|SOURCE_PK|PROCEDURE_OCCURRENCE_ID|PERSON_ID|PERSON_SOURCE_ID|PROCEDURE_START_DATE|PROCEDURE_START_DATETIME|PROCEDURE_END_DATE|PROCEDURE_END_DATETIME|PROCEDURE_TYPE_CONCEPT_ID|RO_SITE|RO_DAILYDOSECGRAY|RO_CUMDOSEINCGRAY|RO_FRACTIONS|RO_MODALITY|RO_TECHNIQUE|RO_TX_INTENT|DX_ICD_CODE|DX_ICD_DESCRIPTION|DX_CONFIRM_SOURCE|DX_HISTOLOGY|DX_DISTANT_METS|DX_HISTOLOGICAL_GRADE|DX_STAGE|DX_STAGE_T|DX_STAGE_N|DX_STAGE_M|RO_BEAM_ENERGY|RO_PLANNED_FRACTIONS|RO_PLANNED_DOSE_PER_FX|RO_N_DAILY_DOSES|RO_COURSE_STATUS|Modified_DtTm';

-- SET NOCOUNT ON;
SELECT 'Mosaiq RadOncTx(OMOP_RO_PROCEDURE_OCCURRENCE)' AS IDENTITY_CONTEXT
        ,rotx.sit_set_id	                                 	AS SOURCE_PK
        ,rotx.sit_set_id	                                     	AS PROCEDURE_OCCURRENCE_ID
        ,CONCAT(LTRIM(RTRIM(rotx.MRN)), '')	                 	AS PERSON_ID
        ,rotx.pat_id1                                                   AS PERSON_SOURCE_ID
        ,isNULL(FORMAT(rotx.tx_startdate,'yyyy-MM-dd 00:00:00'),'')	AS PROCEDURE_START_DATE
        ,isNULL(FORMAT(rotx.tx_startdate,'yyyy-MM-dd HH:mm:ss'),'')	AS PROCEDURE_START_DATETIME
	,isNULL(FORMAT(rotx.tx_enddate,'yyyy-MM-dd 00:00:00'),'')	AS PROCEDURE_END_DATE
        ,isNULL(FORMAT(rotx.tx_enddate,'yyyy-MM-dd HH:mm:ss'),'')	AS PROCEDURE_END_DATETIME
	,'EHR RECORD'		                                 	AS PROCEDURE_TYPE_CONCEPT_ID
	,CONCAT(REPLACE(LTRIM(RTRIM(rotx.rx_site_name)), '|', '/'), '')	AS RO_SITE
	,CONCAT(rotx.dlyDoseIncGray, '')                        	AS RO_DAILYDOSECGRAY
	,CONCAT(rotx.cumDoseIncGray, '')                        	AS RO_CUMDOSEINCGRAY
	,CONCAT(rotx.fractions_tx, '')                          	AS RO_FRACTIONS
	,CONCAT(LTRIM(RTRIM(rotx.Modality)), '')        		AS RO_MODALITY
	,CONCAT(LTRIM(RTRIM(rotx.Technique)), '')               	AS RO_TECHNIQUE
	,CONCAT(LTRIM(RTRIM(rotx.Tx_Intent)), '')                	AS RO_TX_INTENT
	,isNULL(LTRIM(RTRIM(rotx.dxcode)),'')                           AS DX_ICD_CODE
	,isNULL(REPLACE(LTRIM(RTRIM(rotx.dxdesc)), '|', '/'),'')        AS DX_ICD_DESCRIPTION
	,CONCAT(LTRIM(RTRIM(rotx.Diag_Confirm)), '')	                AS DX_CONFIRM_SOURCE
	--,isNULL(CAST(rotx.Histology as varchar(15)),'') AS DX_HISTOLOGY
        ,isNULL(CAST(CAST(FLOOR(Histology) AS int) / 10 AS varchar(4)) + '/' +
           CAST(CAST(FLOOR(Histology) AS int) % 10 AS varchar(1)), '')  AS DX_HISTOLOGY
	,CONCAT(LTRIM(RTRIM(rotx.Dist_Mets_1)), '')                 	AS DX_DISTANT_METS
	,CONCAT(LTRIM(RTRIM(rotx.Hist_Grade)), '')              	AS DX_HISTOLOGICAL_GRADE
	,isNULL(LTRIM(RTRIM(rotx.Stage_Group)), '')                     AS DX_STAGE
	,isNULL(LTRIM(RTRIM(rotx.T_Stage)), '')                         AS DX_STAGE_T
	,isNULL(LTRIM(RTRIM(rotx.N_Stage)), '')                         AS DX_STAGE_N
	,isNULL(LTRIM(RTRIM(rotx.M_Stage)), '')                         AS DX_STAGE_M
	,CONCAT(LTRIM(RTRIM(rotx.Energy)), '')	                        AS RO_BEAM_ENERGY
	,isNULL(CAST(rotx.planned_fractions AS varchar(20)), '')        AS RO_PLANNED_FRACTIONS
	,isNULL(CAST(rotx.planned_dose_per_fx AS varchar(20)), '')      AS RO_PLANNED_DOSE_PER_FX
	,isNULL(CAST(rotx.n_daily_doses AS varchar(20)), '')            AS RO_N_DAILY_DOSES
	,isNULL(LTRIM(RTRIM(rotx.course_status)),'')                    AS RO_COURSE_STATUS
	,isNULL(FORMAT(rotx.run_date,'yyyy-MM-dd HH:mm:ss'),'')	        AS Modified_DtTm
FROM  MosaiqAdmin.dbo.Ref_RadOncTx rotx
WHERE rotx.tx_startdate >= '20150101'
    AND rotx.run_date >= @fromDate   -- isInc = 'Y': rows inserted or changed in the last 2 months; 'N': all rows
;
