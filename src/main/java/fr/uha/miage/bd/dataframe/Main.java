package fr.uha.miage.bd.dataframe;

import static fr.uha.miage.bd.dataframe.utils.Utils.*;
import static  org.apache.spark.sql.functions.*;

import java.io.File;
import java.io.Serializable;
import java.net.URI;

import fr.uha.miage.bd.dataframe.utils.CloseableIterator;
import scala.Tuple2;

import org.apache.spark.SparkConf;
import org.apache.spark.api.java.JavaSparkContext;
import org.apache.spark.api.java.function.MapFunction;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Encoder;
import org.apache.spark.sql.Encoders;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.expressions.Window;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructField;

public class Main {

	// Structured Dataset
	public static class Country implements Serializable {

	    public String continent;

	    public String country;

	    public double improvement;

	    public Country() {}

	    public Country(String continent, String country, double improvement) {
	        this.continent = continent;
	        this.country = country;
	        this.improvement = improvement;
	    }

	    public String getContinent() {
	        return continent;
	    }

	    public void setContinent(String continent) {
	        this.continent = continent;
	    }

	    public String getCountry() {
	        return country;
	    }

	    public void setCountry(String country) {
	        this.country = country;
	    }

	    public double getImprovement() {
	        return improvement;
	    }

	    public void setImprovement(double improvement) {
	        this.improvement = improvement;
	    }

	}
	
	public static void main(String[] args) throws Exception {

		long start = System.currentTimeMillis();
		SparkConf conf = new SparkConf().setAppName("dataframe");

		String master = System.getProperty("spark.master");
		if (master == null || master.trim().length() == 0) {
			System.out.println("No master found ; running locally");
			conf.setMaster("local[*]")
				.set("spark.driver.host", "127.0.0.1")
				;
		} else {
			System.out.println("Master found to be " + master);
		}

		// Tries to determine necessary jar
		String source = Main.class.getProtectionDomain().getCodeSource().getLocation().getPath();
		if (source.endsWith(".jar")) {
			conf.setJars(new String [] {source});
		}
		
		File inFile = new File("IDH.csv");
		downloadIfAbsent(new URI("https://svn.ensisa.uha.fr/bd/IDH.csv").toURL(), inFile);
		
		try (SparkSession spark = SparkSession.builder().config(conf).getOrCreate()) {
			
			// Other Dataset :
			Dataset<Row> raw = spark.read().format("csv")
					.option("sep", ";")
					.option("header", "true")
					.option("encoding", "UTF-8")
					.load(inFile.getAbsolutePath());

			// Structured Dataset :
//			Encoder<Country> CountryEncoder = Encoders.bean(Country.class);
//
//			Dataset<Row> raw = spark.read().format("csv")
//			    .option("sep", ";")
//			    .option("header", "true")
//			    .option("encoding", "UTF-8")
//			    .schema(DataTypes.createStructType(new StructField[] {
//			        DataTypes.createStructField("Continent", DataTypes.StringType, false),
//			        DataTypes.createStructField("Country", DataTypes.StringType, false),
//			        DataTypes.createStructField("2007", DataTypes.IntegerType, true),
//			        DataTypes.createStructField("2017", DataTypes.IntegerType, true),
//		    	}))
//			    .load(inFile.getAbsolutePath());

			// Other Dataset :
			Dataset<Row> impr = raw.select(col("Continent"), col("Country"), col("2017").minus(col("2007")).divide(col("2007")).as("Improvement"))
				    .where(col("2007").isNotNull());
			
			// Structrud Dataset
//			Dataset<Country> impr = raw
//					.select(col("Continent"), col("Country"), col("2017").minus(col("2007")).divide(col("2007")).as("Improvement"))
//					.where(col("2007").isNotNull())
//				    .as(CountryEncoder); 
			
			// Dataset :
//			Dataset<Row> result;
//			// One should not forget the "Country" column, hence the max_by together with the max aggregators
//			// Check https://spark.apache.org/docs/latest/sql-ref-functions-builtin.html#aggregate-functions
//			result = impr.groupBy("Continent").agg(max_by(col("Country"), col("Improvement")).as("Country"), max("Improvement").as("Improvement"));
			
			// Dataset with Window partition :
//			Dataset<Row> result;
//			// One should not forget the "Country" column, hence the max_by together with the max aggregators
//			// Check https://spark.apache.org/docs/latest/sql-ref-functions-builtin.html#aggregate-functions
//			result = impr
//				    // Adding a new column showing max Improvement of a partition ; the partition is the subset of data that has same 
//				    // The new column is added for each country
//				    .withColumn("max Impr", max(col("Improvement")).over(Window.partitionBy(col("Continent"))))
//				    .where(col("max Impr").equalTo(col("Improvement")))// We only require the max one
//				    .drop("max Impr") // No longer need for this additional column
//				    ;

			// SQL :
			// Cannot access column with no identifiers such as "2017"
			raw.withColumnRenamed("2017", "endYear").withColumnRenamed("2007", "startYear").createOrReplaceTempView("idh");

			Dataset<Row> result = spark.sql( ""
			    + " select Continent, Country, Improvement"
			    + " from ("
			        + " select Continent, Country, Improvement, max(Improvement) over (partition by Continent) as maxImprovement"
			        + " from ("
			            +  "select Continent, Country, ((endYear - startYear) / startYear) as Improvement"
			            + " from idh"
			            + " where endYear is not null"
			        + ")"
			    + ")"
			    + " where maxImprovement = Improvement"
			    );
			
			// Structured Dataset :
//			Dataset<Country> result;
//
//			MapFunction<Country, String> f = c -> c.continent;
//			MapFunction<Tuple2<String, Country>, Country> s = r -> r._2;
//			result = impr.groupByKey(f, Encoders.STRING()).agg(new MaxCountryAggregator().toColumn()).map(s, CountryEncoder);
			
			result.show();
		}

		long s = (System.currentTimeMillis() - start) / 1000;
		String dur = String.format("%d:%02d:%02d", s / 3600, (s % 3600) / 60, (s % 60));
		System.out.println("Analysis completed in " + dur);
	}
}
