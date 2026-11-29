/*
 * ASSIGNMENT 1: Scala Programming and Distributed Data Processing Using RDDs
 * Title       : Student Academic Performance Analysis Using Apache Spark RDDs
 *
 * Run         : sbt run                 (normal run)
 *               sbt "run --hold 300"    (keeps the Spark UI at http://localhost:4040 open for 300 s)
 */

import org.apache.spark.rdd.RDD
import org.apache.spark.sql.SparkSession

// ---------------------------------------------------------------------------
// TASK 1: Entity class "Student"
// A case class is immutable and serializable, so Spark can ship Student
// objects to executors across the cluster.
// ---------------------------------------------------------------------------
case class Student(studentId: Int, name: String, department: String, semester: Int, marks: Double)

object StudentAnalysis {

  private var uiContext: org.apache.spark.SparkContext = _

  private def banner(title: String): Unit = {
    if (uiContext != null) uiContext.setJobDescription(title.trim)   // label each task's jobs in the Spark UI
    println()
    println("=" * 78)
    println(s"  $title")
    println("=" * 78)
  }

  private def printTable(rows: Seq[Student]): Unit = {
    println(f"${"ID"}%-6s ${"Name"}%-20s ${"Department"}%-12s ${"Sem"}%-5s ${"Marks"}%6s")
    println("-" * 54)
    rows.foreach(s => println(f"${s.studentId}%-6d ${s.name}%-20s ${s.department}%-12s ${s.semester}%-5d ${s.marks}%6.1f"))
  }

  def main(args: Array[String]): Unit = {
    val holdSeconds = args.sliding(2).collectFirst { case Array("--hold", n) => n.toInt }.getOrElse(0)

    val spark = SparkSession.builder()
      .appName("Assignment1-StudentPerformance-RDD")
      .master("local[4]")                 // 4 worker threads = simulated 4-core cluster
      .config("spark.ui.port", "4040")
      .getOrCreate()
    val sc = spark.sparkContext
    sc.setLogLevel("ERROR")
    uiContext = spark.sparkContext

    banner("SPARK APPLICATION STARTED")
    println(s"Spark version        : ${sc.version}")
    println(s"Master               : ${sc.master}")
    println(s"Default parallelism  : ${sc.defaultParallelism}")
    println(s"Spark UI             : ${sc.uiWebUrl.getOrElse("n/a")}")

    // -------------------------------------------------------------------------
    // TASK 2: Create multiple Student objects and convert the collection to an RDD
    // -------------------------------------------------------------------------
    val students = Seq(
      Student(101, "Aarav Sharma",    "CSE",   5, 88.5),
      Student(102, "Priya Verma",     "CSE",   5, 72.0),
      Student(103, "Rohan Gupta",     "ECE",   3, 65.5),
      Student(104, "Ananya Singh",    "ECE",   3, 91.0),
      Student(105, "Vikram Rao",      "MECH",  7, 58.0),
      Student(106, "Sneha Iyer",      "IT",    5, 79.5),
      Student(107, "Karan Mehta",     "CIVIL", 1, 69.0),
      Student(108, "Isha Reddy",      "CSE",   3, 95.5),
      Student(109, "Arjun Nair",      "IT",    5, 83.0),
      Student(110, "Meera Joshi",     "MECH",  7, 76.5),
      Student(111, "Siddharth Das",   "ECE",   5, 47.5),
      Student(112, "Kavya Pillai",    "CIVIL", 1, 81.0),
      Student(113, "Rahul Chauhan",   "CSE",   7, 68.0),
      Student(114, "Diya Kapoor",     "IT",    3, 92.5),
      Student(115, "Aditya Kulkarni", "MECH",  5, 73.5),
      Student(116, "Nisha Bansal",    "CIVIL", 3, 55.0),
      Student(117, "Harsh Malhotra",  "ECE",   7, 86.0),
      Student(118, "Pooja Saxena",    "CSE",   1, 77.0),
      Student(119, "Yash Thakur",     "IT",    7, 61.5),
      Student(120, "Tanvi Desai",     "MECH",  3, 89.0),
      Student(121, "Manish Yadav",    "CIVIL", 5, 74.0),
      Student(122, "Ritika Bose",     "ECE",   1, 80.5),
      Student(123, "Varun Menon",     "CSE",   5, 63.0),
      Student(124, "Simran Kaur",     "IT",    1, 87.5)
    )

    // parallelize() distributes the local Scala collection into 4 partitions
    val studentRDD: RDD[Student] = sc.parallelize(students, numSlices = 4).setName("studentRDD")
    studentRDD.cache()   // re-used by many operations below

    banner("TASK 2: Collection converted into RDD")
    println(s"Number of Student objects : ${students.size}")
    println(s"RDD partitions            : ${studentRDD.getNumPartitions}")

    // -------------------------------------------------------------------------
    // TASK 3: RDD operations
    // -------------------------------------------------------------------------

    // 3(a) Display all student records -------------------------------------
    banner("TASK 3(a): Display all student records")
    printTable(studentRDD.collect().toSeq)

    // 3(b) Filter students who scored more than 75 marks -------------------
    banner("TASK 3(b): Students who scored more than 75 marks")
    val above75 = studentRDD.filter(_.marks > 75).sortBy(-_.marks)
    printTable(above75.collect().toSeq)
    println(s"\nTotal students with marks > 75 : ${above75.count()}")

    // 3(c) Total number of students in each department ---------------------
    banner("TASK 3(c): Total number of students in each department")
    val deptCount = studentRDD
      .map(s => (s.department, 1))      // pair RDD
      .reduceByKey(_ + _)               // wide transformation (shuffle)
      .sortByKey()
    println(f"${"Department"}%-12s ${"Students"}%8s")
    println("-" * 21)
    deptCount.collect().foreach { case (d, c) => println(f"$d%-12s $c%8d") }

    // 3(d) Average marks of students ----------------------------------------
    banner("TASK 3(d): Average marks of students")
    // aggregate() computes (sum, count) per partition and then merges partitions
    val (sum, cnt) = studentRDD.map(_.marks).aggregate((0.0, 0L))(
      (acc, m) => (acc._1 + m, acc._2 + 1),
      (a, b)   => (a._1 + b._1, a._2 + b._2)
    )
    println(f"Overall average marks : ${sum / cnt}%.2f  (sum = $sum%.1f, count = $cnt)")
    println(f"Cross-check (mean())  : ${studentRDD.map(_.marks).mean()}%.2f")

    println("\nDepartment-wise average marks:")
    studentRDD.map(s => (s.department, (s.marks, 1)))
      .reduceByKey((a, b) => (a._1 + b._1, a._2 + b._2))
      .mapValues { case (s, c) => s / c }
      .sortByKey()
      .collect()
      .foreach { case (d, avg) => println(f"  $d%-8s : $avg%.2f") }

    // 3(e) Student with the highest marks -----------------------------------
    banner("TASK 3(e): Student with the highest marks")
    val topper = studentRDD.reduce((a, b) => if (a.marks >= b.marks) a else b)
    printTable(Seq(topper))
    println("\nTop 3 students (using takeOrdered):")
    printTable(studentRDD.takeOrdered(3)(Ordering.by[Student, Double](-_.marks)).toSeq)

    // -------------------------------------------------------------------------
    // TASK 4: Transformations vs Actions
    // -------------------------------------------------------------------------
    banner("TASK 4: Transformations vs Actions")
    val tracker = sc.statusTracker
    val jobsBefore = tracker.getJobIdsForGroup(null).length

    var t0 = System.nanoTime()
    val cseStudents = studentRDD.filter(_.department == "CSE")          // transformation
    val cseNames    = cseStudents.map(s => s.name.toUpperCase)          // transformation
    val tTransform  = (System.nanoTime() - t0) / 1e6
    val jobsAfterTransform = tracker.getJobIdsForGroup(null).length

    t0 = System.nanoTime()
    val result     = cseNames.collect()                                 // action
    val tAction    = (System.nanoTime() - t0) / 1e6
    val jobsAfterAction = tracker.getJobIdsForGroup(null).length

    println("Transformations used : filter(), map()   -> return a NEW RDD, nothing is computed")
    println("Action used          : collect()         -> triggers a Spark job and returns data to driver")
    println(f"Time for 2 transformations : $tTransform%8.3f ms | new Spark jobs started: ${jobsAfterTransform - jobsBefore}")
    println(f"Time for 1 action          : $tAction%8.3f ms | new Spark jobs started: ${jobsAfterAction - jobsAfterTransform}")
    println(s"Type returned by transformation : ${cseNames.getClass.getSimpleName}")
    println(s"Type returned by action         : ${result.getClass.getSimpleName} -> ${result.mkString(", ")}")

    println("\n Category        | Operations used in this program")
    println(" ----------------+-----------------------------------------------------------")
    println(" Narrow transf.  | map, filter, mapValues, mapPartitionsWithIndex, glom")
    println(" Wide transf.    | reduceByKey, sortByKey, sortBy (cause a shuffle -> new stage)")
    println(" Actions         | collect, count, reduce, aggregate, mean, takeOrdered, countByKey")

    // -------------------------------------------------------------------------
    // TASK 5: Multiple transformations and Spark's lazy evaluation
    // -------------------------------------------------------------------------
    banner("TASK 5: Lazy evaluation")
    val evaluated = sc.longAccumulator("recordsEvaluated")

    val pipeline = studentRDD
      .map { s => evaluated.add(1); s.copy(marks = s.marks + 5) } // grace marks
      .filter(_.marks >= 60)
      .map(s => (s.department, s.marks))
      .reduceByKey(math.max)

    println("Step 1: Defined map -> filter -> map -> reduceByKey")
    println(s"        Records evaluated so far      : ${evaluated.value}   <- nothing executed yet (LAZY)")
    println(s"        Jobs run so far by this chain : 0 (only the lineage/DAG is recorded)")

    val maxByDept = pipeline.collect().sortBy(_._1)
    println("Step 2: Called ACTION collect()")
    println(s"        Records evaluated now         : ${evaluated.value}  <- whole chain executed in one pass")
    println("        Highest marks (after +5 grace, >= 60) per department:")
    maxByDept.foreach { case (d, m) => println(f"          $d%-6s -> $m%.1f") }

    val again = pipeline.count()
    println(s"Step 3: Called ACTION count() again on the same pipeline -> $again groups")
    println(s"        Records evaluated now         : ${evaluated.value}  <- map stage was SKIPPED: Spark re-used the")
    println( "                                              shuffle files written by the previous job (see 'skipped' stages in UI)")

    // A purely narrow chain has no shuffle files to re-use, so every action recomputes it
    val narrowCount = sc.longAccumulator("narrowEvaluated")
    val narrow = studentRDD.map { s => narrowCount.add(1); s.marks * 1.1 }.filter(_ > 80)
    println(s"Step 4: Defined narrow chain map -> filter     : evaluated ${narrowCount.value} records (lazy)")
    narrow.count()
    println(s"        After 1st action count()             : evaluated ${narrowCount.value} records")
    narrow.count()
    println(s"        After 2nd action count()             : evaluated ${narrowCount.value} records <- recomputed from lineage")
    narrow.cache(); narrow.count()
    println(s"        cache() + 3rd count() (fills cache)  : evaluated ${narrowCount.value} records")
    narrow.count()
    println(s"        4th count() served from cache        : evaluated ${narrowCount.value} records <- no recomputation")

    // -------------------------------------------------------------------------
    // TASK 6: DAG / lineage generated by Spark
    // -------------------------------------------------------------------------
    banner("TASK 6: DAG (RDD lineage) of the implemented operations")
    println("Lineage of deptCount (map -> reduceByKey -> sortByKey):")
    println(deptCount.toDebugString)
    println("\nLineage of lazy-evaluation pipeline (map -> filter -> map -> reduceByKey):")
    println(pipeline.toDebugString)
    println(
      """
        |How to read it: each indentation level '+-' marks a SHUFFLE boundary, i.e. a new
        |STAGE. Narrow operations (map/filter) are pipelined into the same stage; wide
        |operations (reduceByKey/sortByKey) end a stage. The number in (n) is the
        |partition count = number of tasks in that stage. The graphical DAG is visible in
        |the Spark UI (Jobs -> job -> 'DAG Visualization').""".stripMargin)

    // -------------------------------------------------------------------------
    // TASK 7: How Spark distributes the processing tasks
    // -------------------------------------------------------------------------
    banner("TASK 7: Distribution of data and tasks across partitions")
    println(s"Partitions of studentRDD : ${studentRDD.getNumPartitions}  -> 1 task per partition per stage")
    studentRDD
      .mapPartitionsWithIndex { (idx, it) =>
        val list = it.toList
        Iterator((idx, list.size, list.map(_.studentId).mkString(","), Thread.currentThread().getName))
      }
      .collect()
      .foreach { case (idx, n, ids, thread) =>
        println(f"  Partition $idx%d | $n%2d records | ids [$ids] | processed by $thread")
      }

    val deptPartitions = studentRDD.map(s => (s.department, s.marks)).reduceByKey(_ + _, 3)
    println("\nAfter shuffle (reduceByKey with 3 partitions) keys are hash-partitioned:")
    deptPartitions.glom().collect().zipWithIndex.foreach { case (arr, i) =>
      println(s"  Partition $i -> ${arr.map(_._1).mkString(", ")}")
    }

    println("\nCountByKey (action) per semester: " +
      studentRDD.map(s => (s.semester, 1)).countByKey().toSeq.sortBy(_._1).map { case (k, v) => s"Sem$k=$v" }.mkString(", "))

    banner("APPLICATION FINISHED SUCCESSFULLY")
    if (holdSeconds > 0) {
      println(s"Holding Spark UI open at ${sc.uiWebUrl.getOrElse("")} for $holdSeconds seconds ...")
      Thread.sleep(holdSeconds * 1000L)
    }
    spark.stop()
  }
}
