import java.io.IOException;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.IntWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;

/**
 * A Hadoop MapReduce program to count the occurrences of URLs in a dataset.
 * It filters the output to only show URLs that appear more than 5 times.
 */
public class UrlCount {

  /**
   * The Mapper class, which extracts URLs from each line of input.
   * It uses a regular expression to find patterns that look like URLs.
   */
  public static class UrlMapper
       extends Mapper<Object, Text, Text, IntWritable>{

    private final static IntWritable one = new IntWritable(1);
    private Text url = new Text();
    
    // A simple regular expression pattern to match URLs starting with http:// or https://
    // and continuing until the next whitespace character.
    private static final String URL_REGEX = "href=\"([^\"]+)\"";


    private Pattern pattern = Pattern.compile(URL_REGEX, Pattern.CASE_INSENSITIVE);

    public void map(Object key, Text value, Context context
                    ) throws IOException, InterruptedException {
      // Use a Matcher to find all occurrences of the URL pattern in the line.
      Matcher matcher = pattern.matcher(value.toString());
      while (matcher.find()) {
        // Extract the found URL from the matcher.
        String foundUrl = matcher.group(1);
        
        // Remove trailing punctuation that might be included in the match.
        if (foundUrl.endsWith(".")) {
          foundUrl = foundUrl.substring(0, foundUrl.length() - 1);
        }
        
        url.set(foundUrl);
        // Emit the found URL with a count of 1.
        context.write(url, one);
      }
    }
  }

  /**
   * The Combiner class, which performs a local aggregation of the counts.
   * This reduces the amount of data transferred to the Reducer phase.
   * The logic is the same as the WordCount example.
   */
  public static class IntSumCombiner
       extends Reducer<Text,IntWritable,Text,IntWritable> {
    private IntWritable result = new IntWritable();

    public void reduce(Text key, Iterable<IntWritable> values,
                       Context context
                       ) throws IOException, InterruptedException {
      int sum = 0;
      for (IntWritable val : values) {
        sum += val.get();
      }
      result.set(sum);
      context.write(key, result);
    }
  }

  /**
   * The Reducer class, which aggregates the final counts from the Combiners.
   * It also filters the results to only include URLs with a count greater than 5.
   */
  public static class IntSumReducer
       extends Reducer<Text,IntWritable,Text,IntWritable> {
    private IntWritable result = new IntWritable();

    public void reduce(Text key, Iterable<IntWritable> values,
                       Context context
                       ) throws IOException, InterruptedException {
      int sum = 0;
      for (IntWritable val : values) {
        sum += val.get();
      }
      result.set(sum);
      // Only output the URL if its count is greater than 5.
      if (sum > 5) {
        context.write(key, result);
      }
    }
  }

  /**
   * The main driver class to set up and run the Hadoop job.
   */
  public static void main(String[] args) throws Exception {
    Configuration conf = new Configuration();
    Job job = Job.getInstance(conf, "URL count");
    job.setJarByClass(UrlCount.class);
    // Set the mapper class to our new UrlMapper.
    job.setMapperClass(UrlMapper.class);
    job.setCombinerClass(IntSumCombiner.class);
    job.setReducerClass(IntSumReducer.class);
    job.setOutputKeyClass(Text.class);
    job.setOutputValueClass(IntWritable.class);
    FileInputFormat.addInputPath(job, new Path(args[0]));
    FileOutputFormat.setOutputPath(job, new Path(args[1]));
    System.exit(job.waitForCompletion(true) ? 0 : 1);
  }
}
