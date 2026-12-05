# Databricks notebook source
# MAGIC %md
# MAGIC Try to use this sales data with atleast very important and important options...
# MAGIC https://drive.google.com/file/d/1MZI4XIofL-0QpMIr9sFODSKVkexrSZ1A/view?usp=drive_link

# COMMAND ----------

# MAGIC %md
# MAGIC ###1. CSV Advanced Features - 
# MAGIC ######Very Important - path: PathOrPaths, schema: Optional[Union[StructType, str]]=None, sep: Optional[str]=None,header: Optional[Union[bool, str]]=None, inferSchema: Optional[Union[bool, str]]=None, samplingRatio
# MAGIC ######Important - mode (permissive/dropmalformed/failfast), columnNameOfCorruptRecord: Optional[str]=None,  quote: Optional[str]=None, escape: Optional[str]=None, 
# MAGIC Not Important but good to know once - encoding: Optional[str]=None, comment: Optional[str]=None,ignoreLeadingWhiteSpace: Optional[Union[bool, str]]=None, ignoreTrailingWhiteSpace: Optional[Union[bool, str]]=None, nullValue: Optional[str]=None, nanValue: Optional[str]=None, positiveInf: Optional[str]=None, negativeInf: Optional[str]=None, dateFormat: Optional[str]=None, timestampFormat: Optional[str]=None, maxColumns: Optional[Union[int, str]]=None, maxCharsPerColumn: Optional[Union[int, str]]=None, maxMalformedLogPerPartition: Optional[Union[int, str]]=None,   multiLine: Optional[Union[bool, str]]=None, charToEscapeQuoteEscaping: Optional[str]=None, samplingRatio: Optional[Union[float, str]]=None, enforceSchema: Optional[Union[bool, str]]=None, emptyValue: Optional[str]=None, locale: Optional[str]=None, lineSep: Optional[str]=None, pathGlobFilter: Optional[Union[bool, str]]=None, recursiveFileLookup: Optional[Union[bool, str]]=None, modifiedBefore: Optional[Union[bool, str]]=None, modifiedAfter: Optional[Union[bool, str]]=None, unescapedQuoteHandling: Optional[str]=None) -> "DataFrame"

# COMMAND ----------

# MAGIC %md
# MAGIC #### A. Options for handling quotes & Escape
# MAGIC
# MAGIC id,name,remarks
# MAGIC 1,'Ramesh, K.P','Good performer'
# MAGIC 2,'Manoj','Needs ~'special~' attention'

# COMMAND ----------

#When to go for quote: If the data is having delimiter in it..
#When to go for escape: If the data is having quote in it...
struct1="custid int,name string,age double,dt date"
df1=spark.read.schema(struct1).csv("/Volumes/catalog1_dropme/schema1_dropme/volume1_dropme/dir1_dropme/data/malformeddata1.txt",header=False,sep=','
                                   ,quote="'",
                                   escape="~",
                                   comment='#',
                                   ignoreLeadingWhiteSpace=True,
                                   ignoreTrailingWhiteSpace=True,
                                   nullValue='na',
                                   nanValue=-1,
                                   dateFormat='yyyy-dd-MM'#Spark naturally expect date in yyyy-MM-dd format
                                   ,maxColumns=100,maxCharsPerColumn=1000,multiLine=True)#'vini|'s' (vini's)
#quote handles sep in the data & escape handles quote inside the data
df1.show(10,False)

# COMMAND ----------

#How can we get the custom schema or schema splitting of string/other types programatically/intelligently?
#What we are learning here is df1.dtypes, df1.schema, df1.columns

from pyspark.sql.types import StructType,StructField,StringType,IntegerType,FloatType
customschema=StructType([StructField('patientid', StringType(), True), StructField('gender', StringType(), True), StructField('SeniorCitizen', IntegerType(), True), StructField('Married', StringType(), True), StructField('Dependents', StringType(), True), StructField('drugid', IntegerType(), True), StructField('InPatient', StringType(), True), StructField('Multipleillness', StringType(), True), StructField('PaymentMethod', StringType(), True), StructField('DrugCharges', FloatType(), True), StructField('TotalCharges', StringType(), True)])
print(df1.schema)#display the structtype/structfields of our DF by using inferschema first, then i will capture the structure and generate the above customschema & i remove the inferschema..
df1=spark.read.schema(customschema).csv("/Volumes/catalog1_dropme/schema1_dropme/volume1_dropme/dir1_dropme/data/healthcare_data/patients.csv",header=True)
print(df1.columns)
print(df1.dtypes)#Capture the columnname & datatype in a form of list of tuples

#i need to dynamically identify only string columns in the dataframe?
strcols=[]
nonstrcols=[]
colnames_datatypes=df1.dtypes
for i in colnames_datatypes:
    if i[1]=='string':
        strcols.append(i[0])
    else:
        nonstrcols.append(i[0])
print(strcols)
print(nonstrcols)


# COMMAND ----------

# MAGIC %md
# MAGIC #### B. Comments, Multi line, leading and trailing whitespace handling, null and nan handling

# COMMAND ----------

from pyspark.sql.functions import *
struct1="custid int,name string,height float,joindt date,age string"
df1=spark.read.schema(struct1).csv("/Volumes/catalog1_dropme/schema1_dropme/volume1_dropme/dir1_dropme/data/malformeddata1.txt",header=False,mode='permissive'
                                   ,multiLine=True,quote="'",ignoreLeadingWhiteSpace=True,ignoreTrailingWhiteSpace=True,
                                   nullValue='na',nanValue=-1,maxCharsPerColumn='100',modifiedAfter='2026-11-19',dateFormat="yyyy-dd-MM")

display(df1)

# COMMAND ----------

struct1="custid int,name string,age double,dt date,corruptcol string"#yyyy-MM-dd
df1=spark.read.schema(struct1).csv("/Volumes/catalog1_dropme/schema1_dropme/volume1_dropme/dir1_dropme/data/malformeddata2.txt",header=False,sep=',',mode='permissive',columnNameOfCorruptRecord='corruptcol',dateFormat='yyyy-dd-MM'
                                   ,quote="'",
                                   escape="~",
                                   comment='#',
                                   ignoreLeadingWhiteSpace=True,
                                   ignoreTrailingWhiteSpace=True,
                                   nullValue='na',
                                   nanValue=-1
                                   #,dateFormat='yyyy-dd-MM'#Spark naturally expect date in yyyy-MM-dd format
                                   ,maxColumns=100,maxCharsPerColumn=1000,multiLine=True)
df1.show(10,False)

# COMMAND ----------

# MAGIC %md
# MAGIC #### C. Read modes in csv (Important feature)
# MAGIC If any data challenges (malformed data) such as format issue/Datatype issues/column numbers (lesser/more than expected) issue etc.,
# MAGIC ### There are 3 typical read modes and the default read mode is permissive.
# MAGIC ##### 1. permissive — All fields are set to null and corrupted records are placed in a string column called _corrupt_record
# MAGIC ##### 	2. dropMalformed — Drops all rows containing corrupt records (If data type is mismatched or number of columns is less or more).
# MAGIC ##### 3. failFast — Fails when corrupt records are encountered.

# COMMAND ----------

#We learned about few important features mode, columnNameOfCorruptRecord, Quote, Comment
#Question - Corrupt_record column consume more memory because it capturing all the column values(incorrect) in one column. ? Useful for doing RCA (Root Cause Analysis/Debugging)
struct1="custid int,name string,age double,dt date,corrupt_record string"
df1=spark.read.schema(struct1).csv("/Volumes/catalog1_dropme/schema1_dropme/volume1_dropme/dir1_dropme/data/malformeddata.txt",header=False,sep=',',mode='permissive',comment='#',columnNameOfCorruptRecord="corrupt_record",quote="'")
df1.show(10,False)
df1=spark.read.schema(struct1).csv("/Volumes/catalog1_dropme/schema1_dropme/volume1_dropme/dir1_dropme/data/malformeddata.txt",header=False,sep=',',mode='dropMalformed',comment='#',columnNameOfCorruptRecord="corrupt_record",quote="'")
df1.show(10,False)
df1=spark.read.schema(struct1).csv("/Volumes/catalog1_dropme/schema1_dropme/volume1_dropme/dir1_dropme/data/malformeddata.txt",header=False,sep=',',mode='failFast',comment='#',columnNameOfCorruptRecord="corrupt_record",quote="'")
#df1.show(10)
#df1.filter("corrupt_record is not null").write.csv("/Volumes/workspace/default/volumewd36/rejecteddata")
#spark.read.csv("/Volumes/workspace/default/volumewd36/rejecteddata").show()

# COMMAND ----------

# MAGIC %md
# MAGIC ###2. JSON Advanced Features - 
# MAGIC {"key1":"stringval","key2":numberval}<br>
# MAGIC {"key1":"stringval","key2":numberval}<br>
# MAGIC **Very Important** - path,schema,columnNameOfCorruptRecord,dateFormat,timestampFormat,multiLine,pathGlobFilter,recursiveFileLookup<br>
# MAGIC No header, No inferSchema rather primitivesAsString, No sep in json...<br>
# MAGIC **Important/Good to know once(dont try to memorize)** - primitivesAsString(don't do inferSchema), prefersDecimal, allowComments, allowUnquotedFieldNames, `allowSingleQuotes`, lineSep, samplingRatio, dropFieldIfAllNull, modifiedBefore, modifiedAfter, useUnsafeRow(This is performance optimization when the data is loaded into spark memory) <br>
# MAGIC **Not Important** (just try to know once for all) - allowNumericLeadingZero, allowBackslashEscapingAnyCharacter, allowUnquotedControlChars, encoding, locale, allowNonNumericNumbers<br>

# COMMAND ----------

#https://spark.apache.org/docs/latest/sql-data-sources-json.html#data-source-option
#primitivesAsString =True it is equivalent to  inferSchema=False
dfjson1=spark.read.json(path="/Volumes/catalog1_dropme/schema1_dropme/volume1_dropme/dir1_dropme/data/simple_json.txt",primitivesAsString=False,samplingRatio=.01)#equivalent to inferSchema=True
dfjson1.printSchema()
#prefersDecimal
dfjson1=spark.read.json("/Volumes/catalog1_dropme/schema1_dropme/volume1_dropme/dir1_dropme/data/simple_json.txt",prefersDecimal=True)
dfjson1.printSchema()

# COMMAND ----------

#If we don't define structure, it will infer the schema
#str1="id int,name string,amt float,dop date,corruptrecord string"
from pyspark.sql.types import DecimalType,StructField,StructType,StringType,DateType
struct1=StructType([StructField('amt', DecimalType(), True), StructField('dop', DateType(), True), StructField('id', StringType(), True), StructField('name', StringType(), True),StructField('corruptrecord', StringType(), True)])
#dfjson1=spark.read.json("/Volumes/catalog1_dropme/schema1_dropme/volume1_dropme/dir1_dropme/data/simple_json.txt")
#print(dfjson1.schema)
dfjson1=spark.read.schema(struct1).json("/Volumes/catalog1_dropme/schema1_dropme/volume1_dropme/dir1_dropme/data/",modifiedAfter='2026-10-22',dateFormat='yyyy-dd-MM',columnNameOfCorruptRecord="corruptrecord",mode='permissive',pathGlobFilter="simple_json3*.txt",recursiveFileLookup=True,
                                        allowUnquotedFieldNames=True,allowSingleQuotes=True,lineSep='~',allowComments=True,multiLine=False,useUnsafeRow=True,
                                        dropFieldIfAllNull =True)
dfjson1.printSchema()
dfjson1.show(10,False)
#dropFieldIfAllNull =True with no custom schema
dfjson1=spark.read.json("/Volumes/catalog1_dropme/schema1_dropme/volume1_dropme/dir1_dropme/data/",mode='permissive',pathGlobFilter="simple_json3*.txt",recursiveFileLookup=True,
                                        allowUnquotedFieldNames=True,allowSingleQuotes=True,lineSep='~',allowComments=True,multiLine=False,useUnsafeRow=True,
                                        dropFieldIfAllNull =True)


dfjson1.printSchema()
dfjson1.show(10,False)

# COMMAND ----------

#multi line json
str1="id int,name string,amt float,dop date,corruptrecord string"
dfjson1=spark.read.schema(str1).json("/Volumes/catalog1_dropme/schema1_dropme/volume1_dropme/dir1_dropme/data/simple_json_multiline3.txt",dateFormat='yyyy-dd-MM',columnNameOfCorruptRecord="corruptrecord",allowComments=True
                                     ,multiLine=True)
dfjson1.printSchema()
dfjson1.show(10,False)

# COMMAND ----------

# MAGIC %md
# MAGIC ###3. Serialized data Advanced Feature - orc, parquet/delta (very very important & we learn indepth)
# MAGIC - PathOrPaths
# MAGIC - **mergeSchema** - Important interview property (make it proactive/make it driven in the interview) SCHEMA EVOLUTION
# MAGIC - pathGlobFilter
# MAGIC - recursiveFileLookup
# MAGIC - modifiedBefore
# MAGIC - modifiedAfter
# MAGIC Problem statement:
# MAGIC Source is sending data in any way they want...
# MAGIC Day1/source1- 5 cols
# MAGIC Day2/source2 - 7 Cols
# MAGIC
# MAGIC 1. I am reading the dataframe in csv/json...
# MAGIC 2. Writing into a orc/parquet format in a single location.
# MAGIC 3. Reading data in a orc/parquet format using mergeSchema option.

# COMMAND ----------

# MAGIC %md
# MAGIC ###Case study (Schema Evolution very important): 
# MAGIC <br>If the source (external) is sending data to us, if our consumer (Datascience/Dataanalytics) is directly communicated with our source system and asked them to propogate more/less attributes/features without the knowledge of the Dataengineering team? Here we have implement the strategy of Schema Evolution using option mergeSchema
# MAGIC <br>Tell me some challenging task you did in your project?
# MAGIC <br>Story/Articulate building for interview: We get product data from source which get evolved on a frequent basis for eg. product data originally sent without gendra, costprice, purchaseprice, profit/loss metrics, demant information...
# MAGIC <br>Steps to follow:
# MAGIC 1. Collect the data as it is from the source
# MAGIC 2. Convert into orc/parquet format and write to the target by appending the data on a regular interval
# MAGIC 3. Read the data from the target and do the schema evolution and get the evolved dataframe created...

# COMMAND ----------

print("without Schema Evolution")
df1=spark.read.csv("/Volumes/catalog1_dropme/schema1_dropme/volume1_dropme/dir1_dropme/data/schemaevolution/day*",inferSchema=True,header=True)
display(df1)

# COMMAND ----------

print("with schema evolution")
#1. Collect the data (as it is) from the source in an evolving fashion without informing us
#2. Convert into orc/parquet format and write to the target by appending the data on a regular interval
#Performance or Functionality? functionality first...

#Source send data as csv format
df1=spark.read.csv("/Volumes/catalog1_dropme/schema1_dropme/volume1_dropme/dir1_dropme/data/schemaevolution/day1",inferSchema=True,header=True)
#We convert it into intelligent orc format
df1.write.orc("/Volumes/catalog1_dropme/schema1_dropme/volume1_dropme/dir1_dropme/outputdata/schemaevolutionorc/",mode='overwrite')

df2=spark.read.csv("/Volumes/catalog1_dropme/schema1_dropme/volume1_dropme/dir1_dropme/data/schemaevolution/day2",inferSchema=True,header=True)
df2.write.orc("/Volumes/catalog1_dropme/schema1_dropme/volume1_dropme/dir1_dropme/outputdata/schemaevolutionorc/",mode='append')

df3=spark.read.csv("/Volumes/catalog1_dropme/schema1_dropme/volume1_dropme/dir1_dropme/data/schemaevolution/day3",inferSchema=True,header=True)
df3.write.orc("/Volumes/catalog1_dropme/schema1_dropme/volume1_dropme/dir1_dropme/outputdata/schemaevolutionorc/",mode='append')

# COMMAND ----------

#3. Read the data from the target and do the schema evolution and get the evolved dataframe created...
#Extract again the Orc - If we need to access all the columns in a right fashion, then can use schema evolution feature..
df3=spark.read.orc("/Volumes/catalog1_dropme/schema1_dropme/volume1_dropme/dir1_dropme/outputdata/schemaevolutionorc/",mergeSchema=True)
display(df3)

# COMMAND ----------

#Source send data as csv format
df1=spark.read.csv("/Volumes/catalog1_dropme/schema1_dropme/volume1_dropme/dir1_dropme/data/schemaevolution/day1",inferSchema=True,header=True)
#We convert it into intelligent orc format
df1.write.parquet("/Volumes/catalog1_dropme/schema1_dropme/volume1_dropme/dir1_dropme/outputdata/schemaevolutionparquet/",mode='overwrite')

df2=spark.read.csv("/Volumes/catalog1_dropme/schema1_dropme/volume1_dropme/dir1_dropme/data/schemaevolution/day2",inferSchema=True,header=True)
df2.write.parquet("/Volumes/catalog1_dropme/schema1_dropme/volume1_dropme/dir1_dropme/outputdata/schemaevolutionparquet/",mode='append')
df3=spark.read.csv("/Volumes/catalog1_dropme/schema1_dropme/volume1_dropme/dir1_dropme/data/schemaevolution/day3",inferSchema=True,header=True)
df3.write.parquet("/Volumes/catalog1_dropme/schema1_dropme/volume1_dropme/dir1_dropme/outputdata/schemaevolutionparquet/",mode='append')
df4=spark.read.csv("/Volumes/catalog1_dropme/schema1_dropme/volume1_dropme/dir1_dropme/data/schemaevolution/day4",inferSchema=True,header=True)
df4.show()
df4.write.parquet("/Volumes/catalog1_dropme/schema1_dropme/volume1_dropme/dir1_dropme/outputdata/schemaevolutionparquet/",mode='append')

# COMMAND ----------

#3. Read the data from the target and do the schema evolution and get the evolved dataframe created...
#Extract again the parquet - If we need to access all the columns in a right fashion, then can use schema evolution feature..
df_evolved=spark.read.parquet("/Volumes/catalog1_dropme/schema1_dropme/volume1_dropme/dir1_dropme/outputdata/schemaevolutionparquet/"
                              ,mergeSchema=True)
display(df_evolved)

# COMMAND ----------

# MAGIC %md
# MAGIC ###4. Reading data from other formats 

# COMMAND ----------

# MAGIC %md
# MAGIC ####1. Reading csv data

# COMMAND ----------

# DBTITLE 1,read csvout
spark.read.csv("/Volumes/catalog1_dropme/schema1_dropme/volume1_dropme/dir1_dropme/outputdata/csvout").show(2)

# COMMAND ----------

# MAGIC %md
# MAGIC ####2. Reading json data

# COMMAND ----------

# DBTITLE 1,read jsonout
spark.read.json("/Volumes/catalog1_dropme/schema1_dropme/volume1_dropme/dir1_dropme/outputdata/jsonout").show(2)

# COMMAND ----------

# MAGIC %md
# MAGIC ####3. Reading xml data

# COMMAND ----------

# DBTITLE 1,read xmlout
spark.read.xml("/Volumes/catalog1_dropme/schema1_dropme/volume1_dropme/dir1_dropme/outputdata/xmlout",rowTag="cust").show(2)

# COMMAND ----------

# MAGIC %md
# MAGIC ####4. Reading serialized data (orc/parquet/delta)

# COMMAND ----------

# DBTITLE 1,read orc/parquet/delta out
spark.read.orc("/Volumes/catalog1_dropme/schema1_dropme/volume1_dropme/dir1_dropme/outputdata/orcout").show(2)
spark.read.parquet("/Volumes/catalog1_dropme/schema1_dropme/volume1_dropme/dir1_dropme/outputdata/parquetout").show(2)
spark.read.format("delta").load("/Volumes/catalog1_dropme/schema1_dropme/volume1_dropme/dir1_dropme/outputdata/deltaout").show(2)

# COMMAND ----------

# MAGIC %md
# MAGIC ####5. Reading delta files & delta table data - We will heavily learn this under Databricks (Spark)

# COMMAND ----------

df1=spark.read.table("catalog1_dropme.schema1_dropme.custtbl")
df1.write.saveAsTable("catalog1_dropme.schema1_dropme.custtbltarget",mode="overwrite")
display(spark.sql("select * from catalog1_dropme.schema1_dropme.custtbl"))

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from catalog1_dropme.schema1_dropme.custtbl;