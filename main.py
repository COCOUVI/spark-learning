from pyspark.sql import SparkSession
import sys,os

import pyspark
##On importe les fonctions PySpark (funcs) pour créer les UDF et travailler sur les colonnes.
import pyspark.sql.functions as funcs
##On importe les types (types) pour indiquer à Spark le type de donnée que notre fonction renvoie.
import pyspark.sql.types as types

import math

environment = ['PYSPARK_PYTHON', 'PYSPARK_DRIVER_PYTHON']
for var in environment:
    os.environ[var] = sys.executable

session = SparkSession.builder.getOrCreate()

rdd = session.sparkContext.parallelize([1,2,3])
rdd.count()
rdd.collect()

##creer un data frame en spark
df =session.createDataFrame(
  [[1,2,3], [4,5,6]], ['column1', 'column2', 'column3']
)
### affichage des 3 premieres ligne
df.show(n=3)
###les RDD SONT IMMUTABLE CE QU'il faut savoir
"""
Transformation chargées de facon pareseuse ...
Les actions  s'execute une fois appelée et non les transformations
"""

"""
UDF SONT DES FONCTIONS DEFNIS PAR UN USER MAIS QUI A POUR BUT d'ecrire du code python pour l'appliquer 
a nos df
"""
###focntion a mettre dans UDF
def multiply_by_ten(number):
    return number*10.0
def  add_between_col(val1,val2):
    return val1 + val2
##prendre la focntion et passer dans l'udf pour operer une transformation sur le df spark
addition_udf= funcs.udf(add_between_col,types.IntegerType())
multiply_udf = funcs.udf(multiply_by_ten, types.DoubleType())

transformed_df = df.withColumn(
    'multiplied', multiply_udf('column1')
)

transformed_df1 = df.withColumn(
    'col1+col2', addition_udf('column1','column2')
)


"""
withColumn : on crée une nouvelle colonne dans le DataFrame.

'multiplied' : nom de la nouvelle colonne.

multiply_udf('column1') : on applique notre UDF sur chaque valeur de la colonne 'column1'.
Inconvenients:
ils ne peuvent pas changer la ligne dans son ensemble. Si vous souhaitez travailler avec toute la ligne, vous aurez besoin de la carte RDD.
"""
def take_log_in_all_columns(row: types.Row):
     ###transform to python dicionnary
    old_row = row.asDict()
    new_row = {f'log({column_name})': math.sqrt(value) 
                for column_name, value in old_row.items()}
     ## covertion du dico pour respetcer l'immuabilté && creer une new line
    return types.Row(**new_row)

ADULT_COLUMN_NAMES = [
     "age",
     "workclass",
     "fnlwgt",
     "education",
     "education_num",
     "marital_status",
     "occupation",
     "relationship",
     "race",
     "sex",
     "capital_gain",
     "capital_loss",
     "hours_per_week",
     "native_country",
     "income"
 ]
###lire le fichier csv  a partir de la session spark
csv_df = session.read.csv(
     'data/adult.data.csv', header=False, inferSchema=True
 )

### Transformation

"""
header=False

Indique que le CSV n’a pas de ligne d’en-tête.

Spark va alors nommer les colonnes automatiquement : _c0, _c1, _c2, etc.

Si ton CSV avait une première ligne avec les noms de colonnes, tu mettrais header=True.

inferSchema=True

Spark essaie de deviner automatiquement le type de chaque colonne (int, float, string, etc.).

Si tu ne mets pas ça (inferSchema=False), toutes les colonnes seront des chaînes de caractères par défaut.

"""
for new_col, old_col in zip(ADULT_COLUMN_NAMES, csv_df.columns):
     csv_df = csv_df.withColumnRenamed(old_col, new_col)


df3=session.read.format("csv").option("header","true").load("data/adult.data.csv")

df3.show(n=3)



# logarithmic_dataframe = df.rdd.map(take_log_in_all_columns).toDF()
# logarithmic_dataframe.show(n=3)







