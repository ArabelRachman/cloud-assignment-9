from pyspark import SparkConf, SparkContext
from pyspark.streaming import StreamingContext
from operator import add
import json

def update_count(new_vals, total):
    return sum(new_vals) + (total or 0)

conf = SparkConf()
conf.setAppName("twitterapp")
sc = SparkContext(conf=conf)
sc.setLogLevel("ERROR")

ssc = StreamingContext(sc, 5)
ssc.checkpoint("checkpoint_TwitterApp")

tweets = ssc.socketTextStream("localhost", 9009)

def parse_tweet(tweet_json):
    try:
        data = json.loads(tweet_json)
        txt = data.get('text', '').lower()
        usr = data.get('user', {})
        name = usr.get('screen_name', 'unknown')
        return (txt, name)
    except:
        return None

def debug_tweets(rdd):
    try:
        cnt = rdd.count()
        print(f"Total tweets received: {cnt}")
        if cnt > 0:
            sample = rdd.take(1)
            print(f"Sample tweet: {sample}")
    except Exception as e:
        print(f"Error in debug_tweets: {e}")
        
tweets.foreachRDD(debug_tweets)

parsed = tweets.map(parse_tweet).filter(lambda x: x is not None)
window = parsed.window(300, 5)
data_tweets = window.filter(lambda x: 'data' in x[0])

def debug_data(rdd):
    try:
        cnt = rdd.count()
        print(f"Tweets with 'data': {cnt}")
        if cnt > 0:
            sample = rdd.take(1)
            print(f"Sample data tweet: {sample}")
    except Exception as e:
        print(f"Error in debug_data: {e}")
        
data_tweets.foreachRDD(debug_data)

def get_rt_user(tweet):
    txt, name = tweet
    if txt.startswith('rt @'):
        try:
            parts = txt.split(':', 1)
            if len(parts) >= 2:
                rt_user = parts[0].replace('rt @', '').strip()
                return (rt_user, 1)
        except:
            pass
    return None

rt_counts = data_tweets.map(get_rt_user).filter(lambda x: x is not None)
user_rts = rt_counts.updateStateByKey(update_count)

def show_top(time, rdd):
    try:
        top = rdd.takeOrdered(20, key=lambda x: -x[1])
        print(f"\n=== Top 20 influential users at {time} ===")
        for i, (usr, cnt) in enumerate(top, 1):
            print(f"{i}. @{usr}: {cnt} retweets")
    except Exception as e:
        print(f"Error in show_top: {e}")

user_rts.foreachRDD(show_top)

ssc.start()
ssc.awaitTermination()