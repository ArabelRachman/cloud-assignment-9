from pyspark import SparkConf, SparkContext
from pyspark.streaming import StreamingContext
from operator import add
import json
import re

stops = set([
    'i', 'me', 'my', 'myself', 'we', 'our', 'ours', 'ourselves', 'you', 'your', 'yours',
    'yourself', 'yourselves', 'he', 'him', 'his', 'himself', 'she', 'her', 'hers',
    'herself', 'it', 'its', 'itself', 'they', 'them', 'their', 'theirs', 'themselves',
    'what', 'which', 'who', 'whom', 'this', 'that', 'these', 'those', 'am', 'is', 'are',
    'was', 'were', 'be', 'been', 'being', 'have', 'has', 'had', 'having', 'do', 'does',
    'did', 'doing', 'a', 'an', 'the', 'and', 'but', 'if', 'or', 'because', 'as', 'until',
    'while', 'of', 'at', 'by', 'for', 'with', 'about', 'against', 'between', 'into',
    'through', 'during', 'before', 'after', 'above', 'below', 'to', 'from', 'up', 'down',
    'in', 'out', 'on', 'off', 'over', 'under', 'again', 'further', 'then', 'once', 'here',
    'there', 'when', 'where', 'why', 'how', 'all', 'both', 'each', 'few', 'more', 'most',
    'other', 'some', 'such', 'no', 'nor', 'not', 'only', 'own', 'same', 'so', 'than',
    'too', 'very', 's', 't', 'can', 'will', 'just', 'don', 'should', 'now', 'rt'
])

def update_count(new_vals, total):
    return sum(new_vals) + (total or 0)

conf = SparkConf()
conf.setAppName("hashtag_words_app")
sc = SparkContext(conf=conf)
sc.setLogLevel("ERROR")

ssc = StreamingContext(sc, 5)
ssc.checkpoint("checkpoint_Task2")

tweets = ssc.socketTextStream("localhost", 9009)

def parse_tweet(tweet_json):
    try:
        data = json.loads(tweet_json)
        txt = data.get('text', '').lower()
        
        if 'data' not in txt:
            return None
            
        ents = data.get('entities', {})
        tags = ents.get('hashtags', [])
        
        if not tags:
            return None
            
        tag_list = [t['text'].lower() for t in tags]
        return (txt, tag_list)
    except:
        return None

parsed = tweets.map(parse_tweet).filter(lambda x: x is not None)
window = parsed.window(300, 5)

def get_words(txt):
    # clean up urls and mentions
    txt = re.sub(r'http\S+|www\S+|https\S+', '', txt, flags=re.MULTILINE)
    txt = re.sub(r'@\w+', '', txt)
    txt = re.sub(r'#', '', txt)
    
    words = re.findall(r'\b[a-z]{3,}\b', txt)
    words = [w for w in words if w not in stops]
    return words

def make_pairs(tweet):
    txt, tags = tweet
    words = get_words(txt)
    
    pairs = []
    for tag in tags:
        for word in words:
            pairs.append(((tag, word), 1))
    return pairs

tag_word_pairs = window.flatMap(make_pairs)
counts = tag_word_pairs.reduceByKey(add)

def show_results(time, rdd):
    try:
        all_pairs = rdd.collect()
        
        if not all_pairs:
            print(f"\n=== no data at {time} ===")
            return
        
        # group by hashtag
        tag_data = {}
        for (tag, word), cnt in all_pairs:
            if tag not in tag_data:
                tag_data[tag] = []
            tag_data[tag].append((word, cnt))
        
        # get totals per tag
        totals = {}
        for tag, word_cnts in tag_data.items():
            totals[tag] = sum(cnt for word, cnt in word_cnts)
        
        # top 10 tags
        top_tags = sorted(totals.items(), key=lambda x: -x[1])[:10]
        
        print(f"\n{'='*80}")
        print(f"Top 10 Hashtags with Top 10 Words at {time}")
        print(f"{'='*80}")
        
        for rank, (tag, total) in enumerate(top_tags, 1):
            print(f"\n{rank}. #{tag} (Total words: {total})")
            
            # top 10 words for this tag
            words = sorted(tag_data[tag], key=lambda x: -x[1])[:10]
            
            for w_rank, (word, cnt) in enumerate(words, 1):
                print(f"   {w_rank}. {word}: {cnt}")
        
        print(f"{'='*80}\n")
        
    except Exception as e:
        print(f"error: {e}")
        import traceback
        traceback.print_exc()

counts.foreachRDD(show_results)

ssc.start()
ssc.awaitTermination()
