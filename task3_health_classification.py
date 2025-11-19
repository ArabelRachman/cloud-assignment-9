from pyspark import SparkConf, SparkContext
from pyspark.streaming import StreamingContext
from operator import add
import json
import re

def update_count(new_vals, total):
    return sum(new_vals) + (total or 0)

conf = SparkConf()
conf.setAppName("health_classification_app")
sc = SparkContext(conf=conf)
sc.setLogLevel("ERROR")

ssc = StreamingContext(sc, 20)
ssc.checkpoint("checkpoint_Task3")

tweets = ssc.socketTextStream("localhost", 9009)

keywords = ['fever', 'ache', 'pain', 'sick']

health_words = [
    'hospital', 'doctor', 'medical', 'medicine', 'symptom', 'flu', 
    'covid', 'cold', 'ill', 'illness', 'treatment', 'virus', 'infection',
    'headache', 'stomach', 'throat', 'body', 'feel', 'feeling', 'health',
    'bed', 'rest', 'nurse', 'clinic', 'emergency', 'patient', 'disease',
    'sick', 'sickness', 'hurt', 'suffering', 'diagnosed', 'medication'
]

not_health = [
    'music', 'song', 'album', 'concert', 'band', 'love', 'heart',
    'game', 'play', 'win', 'team', 'sport', 'match', 'video',
    'movie', 'film', 'show', 'party', 'dance', 'hate', 'relationship',
    'girlfriend', 'boyfriend', 'beat', 'track', 'listen', 'watching'
]

def parse_tweet(tweet_json):
    try:
        data = json.loads(tweet_json)
        txt = data.get('text', '').lower()
        
        has_kw = any(kw in txt for kw in keywords)
        if not has_kw:
            return None
            
        return txt
    except:
        return None

def classify(txt):
    # clean text
    clean = re.sub(r'http\S+|www\S+|https\S+', '', txt, flags=re.MULTILINE)
    clean = re.sub(r'@\w+', '', clean)
    
    # count health and non-health words
    h_score = sum(1 for w in health_words if w in clean)
    n_score = sum(1 for w in not_health if w in clean)
    
    # check personal context
    personal = bool(re.search(r'\b(i am|i\'m|i have|i\'ve|i feel|my|me)\b', clean))
    
    # simple rules for classification
    is_health = 0
    
    if n_score > 2 and n_score > h_score:
        is_health = 0
    elif h_score >= 2:
        is_health = 1
    elif personal and any(kw in clean for kw in keywords):
        is_health = 1
    else:
        is_health = 0
    
    return (is_health, txt)

parsed = tweets.map(parse_tweet).filter(lambda x: x is not None)
window = parsed.window(300, 20)
classified = window.map(classify)

def show_results(time, rdd):
    try:
        all_tweets = rdd.collect()
        
        if not all_tweets:
            print(f"\n=== no health keyword tweets at {time} ===")
            return
        
        total = len(all_tweets)
        health = sum(1 for is_h, txt in all_tweets if is_h == 1)
        percent = (health / total * 100) if total > 0 else 0
        
        print(f"\n{'='*80}")
        print(f"health tweet classification at {time}")
        print(f"{'='*80}")
        print(f"total with health keywords: {total}")
        print(f"health-related: {health}")
        print(f"non-health: {total - health}")
        print(f"\npercentage health-related: {percent:.2f}%")
        print(f"{'='*80}")
        
        # samples for verification
        print(f"\nsample health tweets:")
        h_samples = [txt for is_h, txt in all_tweets if is_h == 1][:3]
        for i, s in enumerate(h_samples, 1):
            print(f"{i}. {s[:150]}...")
        
        print(f"\nsample non-health tweets:")
        n_samples = [txt for is_h, txt in all_tweets if is_h == 0][:3]
        for i, s in enumerate(n_samples, 1):
            print(f"{i}. {s[:150]}...")
        
        print(f"{'='*80}\n")
        
    except Exception as e:
        print(f"error: {e}")
        import traceback
        traceback.print_exc()

classified.foreachRDD(show_results)

ssc.start()
ssc.awaitTermination()
