from pyspark.sql import SparkSession
from pyspark.sql.functions import avg
import csv


def main():
    spark = (
      SparkSession.builder \
    .appName("Student Data Analysis") \
    .master("local[*]") \
    .config("spark.hadoop.fs.permissions.umask-mode", "000") \
    .getOrCreate()
    )

    data = [
        (1, "Ahmed", 85),
        (2, "Omar", 75),
        (3, "Ali", 90),
        (4, "Mona", 65),
        (5, "Sara", 95),
        (6, "Youssef", 80),
        (7, "Nour", 70),
    ]
    columns = ["ID", "Name", "Grade"]
    df = spark.createDataFrame(data, columns)

    print("\n1) ALL STUDENT RECORDS")
    df.show()

    print("\n2) DATAFRAME SCHEMA")
    df.printSchema()

    filtered_df = df.filter(df["Grade"] >= 80)
    print("\n3) STUDENTS WITH GRADES >= 80")
    filtered_df.show()

    total_students = df.count()
    print(f"\n4) TOTAL NUMBER OF STUDENTS: {total_students}")

    average_grade = df.select(avg("Grade").alias("Average_Grade")).first()["Average_Grade"]
    print(f"\n5) AVERAGE GRADE: {average_grade:.2f}")

    print("\n6) STUDENT NAMES AND GRADES")
    df.select("Name", "Grade").show()

    output_file = "filtered_students.csv"

    with open(output_file, "w", newline="", encoding="utf-8") as file:
        writer = csv.writer(file)
        writer.writerow(["ID", "Name", "Grade"])

        for row in filtered_df.collect():
            writer.writerow([row.ID, row.Name, row.Grade])

    print(f"\n7) FILTERED RESULTS SAVED IN: {output_file}")

    spark.stop()


if __name__ == "__main__":
    main()
