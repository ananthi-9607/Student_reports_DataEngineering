# Databricks notebook source
students_df.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("workspace.default.students")


# COMMAND ----------

cursor.execute("SELECT * FROM students")
records = cursor.fetchall()

students_df = spark.createDataFrame(
    records,
    ["student_id", "student_name", "email", "department_id", "admission_year"]
)

display(students_df)

# COMMAND ----------

students_df=spark.sql("select * from students")


# COMMAND ----------

cursor.execute("SELECT * FROM students")
print(cursor.fetchall())

# COMMAND ----------

students_df.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("workspace.default.students")

# COMMAND ----------

subjects_df.write\
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("workspace.default.subjects")

# COMMAND ----------

exams_df.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("workspace.default.exams")
student_marks_df.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("workspace.default.student_marks")

# COMMAND ----------

departments_df.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("workspace.default.departments")

# COMMAND ----------

cursor.execute("select * from exams")
display(cursor.fetchall())
cursor.execute("select * from subjects")
display(cursor.fetchall())

# COMMAND ----------

cursor.executemany(
    "INSERT INTO exams VALUES (?, ?, ?, ?)",
    [
        (304, "Internal Exam 3", "2026-12-05", 5),
        (305, "Practical Exam", "2026-12-10", 5),
        (306, "Semester Exam", "2026-12-20", 5),
        (307, "Model Exam", "2026-12-25", 5),
        (308, "Unit Test", "2026-12-28", 5)
    ]
)
conn.commit()

# COMMAND ----------

cursor.executemany(
    "INSERT INTO subjects VALUES (?, ?, ?, ?)",
    [
        (205, "Thermodynamics", 14, 5),
        (206, "Electrical Machines", 15, 5),
        (207, "Chemical Processes", 16, 5),
        (208, "Structural Design", 17, 5),
        (209, "Aerodynamics", 18, 5),
        (210, "Medical Electronics", 19, 5),
        (211, "Environmental Science", 20, 5),
        (212, "Robotics", 21, 5),
        (213, "Artificial Intelligence", 22, 5),
        (214, "Nanomaterials", 23, 5),
        (215, "Automobile Design", 24, 5),
        (216, "Agricultural Technology", 25, 5)
    ]
)
conn.commit()

# COMMAND ----------






cursor.executemany(
    "INSERT INTO students VALUES (?, ?, ?, ?, ?)",
    [
        (106, "Karthik", "karthik@gmail.com", 14, 2024),
        (107, "Sneha", "sneha@gmail.com", 15, 2023),
        (108, "Vijay", "vijay@gmail.com", 16, 2024),
        (109, "Meena", "meena@gmail.com", 17, 2023),
        (110, "Rahul", "rahul@gmail.com", 18, 2024),
        (111, "Anitha", "anitha@gmail.com", 19, 2023),
        (112, "Surya", "surya@gmail.com", 20, 2024),
        (113, "Nisha", "nisha@gmail.com", 21, 2023),
        (114, "Ajay", "ajay@gmail.com", 22, 2024),
        (115, "Keerthi", "keerthi@gmail.com", 23, 2023),
        (116, "Manoj", "manoj@gmail.com", 24, 2024),
        (117, "Pooja", "pooja@gmail.com", 25, 2023)
    ]
)
conn.commit()

# COMMAND ----------

cursor.execute("select * from departments")
display(cursor.fetchall())

# COMMAND ----------

cursor.executemany("""INSERT INTO departments VALUES(?,?,?)""",
                   [(14,"Mechanical Engineering","Prof. Smith"),
(15,"Electrical Engineering","Prof. Johnson"),
(16,"Chemical Engineering","Prof. Patel"),
(17,"Civil Engineering","Prof. Lee"),
(18,"Aerospace Engineering","Prof. Davis"),
(19,"Biomedical Engineering","Prof. Kim"),
(20,"Environmental Engineering","Prof. Nguyen"),
(21,"Mechatronics Engineering","Prof. Chen"),
(22,"Robotics Engineering","Prof. Park"),
(23,"Nanotechnology Engineering","Prof. Lee"),
(24,"Robotics Engineering","Prof. Kim"),
(25,"Mechatronics Engineering","Prof. Chen"),
(26,"Robotics Engineering","Prof. Park"),
(27,"Nanotechnology Engineering","Prof. Lee")])

# COMMAND ----------

spark.sql("SHOW TABLES IN workspace.default").show()

# COMMAND ----------

departments_df.write.format("delta").mode("overwrite").saveAsTable("workspace.default.departments")

subjects_df.write.format("delta").mode("overwrite").saveAsTable("workspace.default.subjects")

exams_df.write.format("delta").mode("overwrite").saveAsTable("workspace.default.exams")

student_marks_df.write.format("delta").mode("overwrite").saveAsTable("workspace.default.student_marks")

# COMMAND ----------

catalog = spark.catalog.currentCatalog()
schema = spark.catalog.currentDatabase()

print("Catalog:", catalog)
print("Schema:", schema)

# COMMAND ----------

# Check current catalog
print("Current Catalog:", spark.catalog.currentCatalog())

# Check current database/schema
print("Current Schema:", spark.catalog.currentDatabase())

# COMMAND ----------

display(departments_df)
display(subjects_df)
display(exams_df)
display(student_marks_df)

# COMMAND ----------

cursor.execute("SELECT * FROM departments")
records = cursor.fetchall()

departments_df = spark.createDataFrame(
    records,
    ["department_id", "department_name", "hod_name"]
)
# Subjects
cursor.execute("SELECT * FROM subjects")
records = cursor.fetchall()

subjects_df = spark.createDataFrame(
    records,
    ["subject_id", "subject_name", "department_id", "semester"]
)


# Exams
cursor.execute("SELECT * FROM exams")
records = cursor.fetchall()

exams_df = spark.createDataFrame(
    records,
    ["exam_id", "exam_name", "exam_date", "semester"]
)


# Student Marks
cursor.execute("SELECT * FROM student_marks")
records = cursor.fetchall()

student_marks_df = spark.createDataFrame(
    records,
    ["mark_id", "student_id", "subject_id",
     "exam_id", "marks", "grade"]
)

# COMMAND ----------


cursor.executemany("""
INSERT INTO departments VALUES (?, ?, ?)
""", [
    (1, "CSE", "Dr. Kumar"),
    (2, "IT", "Dr. Priya"),
    (3, "ECE", "Dr. Ravi")
])


cursor.executemany("""
INSERT INTO students VALUES (?, ?, ?, ?, ?)
""", [
    (101, "Arun", "arun@gmail.com", 1, 2024),
    (102, "Priya", "priya@gmail.com", 2, 2024),
    (103, "Ravi", "ravi@gmail.com", 3, 2023),
    (104, "Divya", "divya@gmail.com", 1, 2024)
])

# Subjects
cursor.executemany("""
INSERT INTO subjects VALUES (?, ?, ?, ?)
""", [
    (201, "Java", 1, 5),
    (202, "Python", 2, 5),
    (203, "Networks", 1, 5),
    (204, "Embedded Systems", 3, 5)
])

# Exams
cursor.executemany("""
INSERT INTO exams VALUES (?, ?, ?, ?)
""", [
    (301, "Internal Exam 1", "2026-11-10", 5),
    (302, "Internal Exam 2", "2026-11-25", 5)
])

# Student Marks
cursor.executemany("""
INSERT INTO student_marks VALUES (?, ?, ?, ?, ?, ?)
""", [
    (1, 101, 201, 301, 85, "A"),
    (2, 101, 202, 301, 90, "A+"),
    (3, 102, 202, 301, 95, "A+"),
    (4, 103, 204, 301, 75, "B"),
    (5, 104, 201, 302, 92, "A+")
])

conn.commit()

# COMMAND ----------

cursor.execute("""
CREATE TABLE IF NOT EXISTS student_marks (
    mark_id INTEGER PRIMARY KEY,
    student_id INTEGER,
    subject_id INTEGER,
    exam_id INTEGER,
    marks INTEGER,
    grade TEXT,
    FOREIGN KEY (student_id) REFERENCES students(student_id),
    FOREIGN KEY (subject_id) REFERENCES subjects(subject_id),
    FOREIGN KEY (exam_id) REFERENCES exams(exam_id)
)
""")

conn.commit()

# COMMAND ----------

cursor.execute("""
CREATE TABLE IF NOT EXISTS exams (
    exam_id INTEGER PRIMARY KEY,
    exam_name TEXT,
    exam_date TEXT,
    semester INTEGER
)
""")

# COMMAND ----------

cursor.execute("""
CREATE TABLE IF NOT EXISTS subjects (
    subject_id INTEGER PRIMARY KEY,
    subject_name TEXT,
    department_id INTEGER,
    semester INTEGER,
    FOREIGN KEY (department_id)
    REFERENCES departments(department_id)
)
""")

# COMMAND ----------

cursor.execute("""
CREATE TABLE IF NOT EXISTS students (
    student_id INTEGER PRIMARY KEY,
    student_name TEXT,
    email TEXT,
    department_id INTEGER,
    admission_year INTEGER,
    FOREIGN KEY (department_id)
    REFERENCES departments(department_id)
)
""")

# COMMAND ----------

cursor.execute("DROP TABLE IF EXISTS students")
conn.commit()

# COMMAND ----------

cursor.execute("SELECT * FROM students")

records = cursor.fetchall()

columns = ["student_id", "student_name", "email",
           "department_id", "admission_year"]

students_df = spark.createDataFrame(records, columns)

display(students_df)

# COMMAND ----------

conn.execute("PRAGMA foreign_keys = ON")

# COMMAND ----------

cursor.execute("SELECT * FROM students")
print(cursor.fetchall())

# COMMAND ----------

cursor.execute("""
SELECT name FROM sqlite_master
WHERE type = 'table'
""")

print(cursor.fetchall())

# COMMAND ----------

cursor.execute("""CREATE TABLE IF NOT EXISTS departments (
    department_id INTEGER PRIMARY KEY,
    department_name TEXT,
    hod_name TEXT
)""")


# COMMAND ----------

import sqlite3
conn=sqlite3.connect("/tmp/students.db")
cursor=conn.cursor()
print("Database created successfully")