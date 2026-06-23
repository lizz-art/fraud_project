FROM jupyter/pyspark-notebook:latest
RUN pip install pandas numpy matplotlib seaborn scikit-learn kafka-python cassandra-driver