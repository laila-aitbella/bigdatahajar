import feedparser
import json
from kafka import KafkaProducer
from datetime import datetime
import time
import logging
import re
import pickle
import os
from config import Config

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(message)s',
    handlers=[
        logging.FileHandler('logs/producer.log', encoding='utf-8'),
        logging.StreamHandler()
    ]
)
logger = logging.getLogger(__name__)


class SimpleProducer:
    def __init__(self):
        # Subreddits orientés Tesla + finance
        self.subreddits = [
            # très Tesla
            'teslamotors',
            'teslainvestorsclub',
            'TeslaLounge',
            'RealTesla',
            'teslamodel3',
            'TeslaModelY',

            # finance + marchés (on filtrera sur Tesla)
            'stocks',
            'investing',
            'stockmarket',
            'wallstreetbets',
            'electricvehicles',
        ]

        # Flux RSS externe Nasdaq pour TSLA
        self.nasdaq_feed_url = "https://www.nasdaq.com/feed/rssoutbound?symbol=TSLA"

        # Kafka Producer
        self.producer = KafkaProducer(
            bootstrap_servers=[Config.KAFKA_BOOTSTRAP_SERVERS],
            value_serializer=lambda v: json.dumps(v).encode('utf-8')
        )

        # Persistance des posts vus
        self.seen_posts_file = 'data/seen_posts.pkl'
        os.makedirs('data', exist_ok=True)
        self.seen_posts = self.load_seen_posts()

        logger.info("=" * 60)
        logger.info("PRODUCER DÉMARRÉ")
        logger.info(f"Posts déjà vus: {len(self.seen_posts)}")
        logger.info("=" * 60)

    # -------------------------------------------------
    # Gestion "posts vus"
    # -------------------------------------------------
    def load_seen_posts(self):
        """Charge les posts déjà vus depuis un fichier"""
        try:
            if os.path.exists(self.seen_posts_file):
                with open(self.seen_posts_file, 'rb') as f:
                    seen_posts = pickle.load(f)
                    logger.info(f"✓ Posts chargés: {len(seen_posts)}")
                    return seen_posts
        except Exception as e:
            logger.error(f"Erreur chargement posts vus: {e}")

        logger.info("✓ Nouveau set de posts vus créé")
        return set()

    def save_seen_posts(self):
        """Sauvegarde les posts vus dans un fichier"""
        try:
            with open(self.seen_posts_file, 'wb') as f:
                pickle.dump(self.seen_posts, f)
        except Exception as e:
            logger.error(f"Erreur sauvegarde posts vus: {e}")

    # -------------------------------------------------
    # Nettoyage + détection Tesla
    # -------------------------------------------------
    def clean_text(self, text):
        """Nettoyage basique"""
        if not text:
            return ""

        # Enlever HTML
        text = re.sub(r'<[^>]+>', '', text)

        # Enlever entités HTML
        text = text.replace('&amp;', '&')
        text = text.replace('&lt;', '<')
        text = text.replace('&gt;', '>')
        text = text.replace('&#32;', ' ')
        text = re.sub(r'&#\d+;', ' ', text)

        # Nettoyer espaces
        text = ' '.join(text.split())

        return text

    def is_tesla_related(self, title, content):
        """Vérifie si c'est lié à Tesla"""
        text = (title + ' ' + content).lower()

        keywords = [
            'tesla', 'tsla', '$tsla', 'elon', 'musk',
            'model 3', 'model y', 'model s', 'model x',
            'cybertruck', 'autopilot', 'fsd'
        ]

        return any(keyword in text for keyword in keywords)

    # -------------------------------------------------
    # Reddit
    # -------------------------------------------------
    def extract_post(self, entry, subreddit):
        """Extrait les données d'un post Reddit"""
        try:
            # ID
            post_id = entry.link.split('/')[-2] if '/' in entry.link else entry.id

            if post_id in self.seen_posts:
                return None

            # Texte
            title = entry.title if hasattr(entry, 'title') else ''
            content = entry.summary if hasattr(entry, 'summary') else ''

            title = self.clean_text(title)
            content = self.clean_text(content)

            # Pour les subreddits généraux, ne garder que Tesla
            if subreddit.lower() in {'wallstreetbets', 'stocks', 'investing', 'stockmarket'}:
                if not self.is_tesla_related(title, content):
                    return None

            # Auteur
            author = 'unknown'
            if hasattr(entry, 'author'):
                author = entry.author.split('/')[-1] if '/' in entry.author else entry.author

            # Date
            published = entry.published if hasattr(entry, 'published') else datetime.now().isoformat()

            # Document
            data = {
                'id': post_id,
                'title': title,
                'content': content,
                'author': author,
                'subreddit': subreddit,
                'source': 'reddit',
                'link': entry.link,
                'published': published,
                'collected_at': datetime.now().isoformat()
            }

            self.seen_posts.add(post_id)
            self.save_seen_posts()
            return data

        except Exception as e:
            logger.error(f"Erreur extraction Reddit: {e}")
            return None

    def fetch_subreddit(self, subreddit):
        """Récupère posts d'un subreddit (plusieurs flux RSS)"""
        posts = []

        feeds = [
            f'https://www.reddit.com/r/{subreddit}/new/.rss',
            f'https://www.reddit.com/r/{subreddit}/hot/.rss',
            f'https://www.reddit.com/r/{subreddit}/rising/.rss',
            f'https://www.reddit.com/r/{subreddit}/top/.rss?t=day'
        ]

        for feed_url in feeds:
            try:
                feed = feedparser.parse(feed_url)

                for entry in feed.entries:
                    post = self.extract_post(entry, subreddit)
                    if post:
                        posts.append(post)

                time.sleep(2)  # ne pas spammer Reddit

            except Exception as e:
                logger.error(f"Erreur {feed_url}: {e}")

        return posts

    # -------------------------------------------------
    # Nasdaq TSLA RSS
    # -------------------------------------------------
    def fetch_nasdaq_tsla(self):
        """Récupère les articles Nasdaq liés à TSLA"""
        articles = []
        logger.info("Fetching Nasdaq TSLA RSS...")

        try:
            feed = feedparser.parse(self.nasdaq_feed_url)

            for entry in feed.entries:
                title = self.clean_text(getattr(entry, 'title', ''))
                summary = self.clean_text(getattr(entry, 'summary', ''))
                link = getattr(entry, 'link', None)

                if not link:
                    continue

                article_id = link  # unique pour Nasdaq

                if article_id in self.seen_posts:
                    continue

                content = f"{title}. {summary}".strip()

                # Normalement tout est sur TSLA, mais on peut filtrer par sécurité
                if not self.is_tesla_related(title, summary):
                    # Si tu veux vraiment tout garder, commente ce if
                    pass

                published = getattr(entry, 'published', datetime.now().isoformat())

                data = {
                    'id': article_id,
                    'title': title,
                    'content': content,
                    'author': getattr(entry, 'author', 'nasdaq'),
                    'subreddit': 'nasdaq_tsla',   # pour le consumer / logs
                    'source': 'nasdaq',
                    'symbol': 'TSLA',
                    'link': link,
                    'published': published,
                    'collected_at': datetime.now().isoformat()
                }

                self.seen_posts.add(article_id)
                self.save_seen_posts()
                articles.append(data)

        except Exception as e:
            logger.error(f"Erreur fetch Nasdaq TSLA: {e}")

        logger.info(f"✓ {len(articles)} articles Nasdaq récupérés")
        return articles

    # -------------------------------------------------
    # Kafka
    # -------------------------------------------------
    def send_to_kafka(self, data):
        """Envoie un document dans Kafka"""
        try:
            self.producer.send(Config.KAFKA_TOPIC, value=data)
            self.producer.flush()
            return True
        except Exception as e:
            logger.error(f"Erreur Kafka: {e}")
            return False

    # -------------------------------------------------
    # Collecte initiale
    # -------------------------------------------------
    def collect_initial(self):
        """Collecte initiale (Reddit + Nasdaq)"""
        logger.info("\nCOLLECTE INITIALE")
        logger.info("-" * 60)

        total = 0

        # 1) Reddit
        for subreddit in self.subreddits:
            logger.info(f"\nFetching r/{subreddit}...")

            posts = self.fetch_subreddit(subreddit)

            sent = 0
            for post in posts[:25]:
                if self.send_to_kafka(post):
                    sent += 1
                    total += 1
                    logger.info(
                        f"  [{sent}] "
                        f"{post.get('source', 'reddit'):7} | "
                        f"r/{post['subreddit']:18} | "
                        f"{post['title'][:60]}..."
                    )
                time.sleep(0.3)

            logger.info(f"✓ {sent} posts de r/{subreddit}")

        

        logger.info(f"\n✓ TOTAL: {total} documents envoyés dans Kafka")
        return total

    # -------------------------------------------------
    # Streaming temps réel
    # -------------------------------------------------
    def stream_realtime(self, interval=300):
        """Streaming temps réel"""
        logger.info("\n" + "=" * 60)
        logger.info("STREAMING TEMPS RÉEL")
        logger.info("Ctrl+C pour arrêter")
        logger.info("=" * 60)

        cycle = 1

        try:
            while True:
                logger.info(f"\nCycle {cycle} - {datetime.now().strftime('%H:%M:%S')}")

                new_posts = 0

                # Reddit
                for subreddit in self.subreddits:
                    posts = self.fetch_subreddit(subreddit)

                    for post in posts:
                        if self.send_to_kafka(post):
                            new_posts += 1
                            logger.info(
                                f"  NEW: reddit | r/{post['subreddit']:18} | "
                                f"{post['title'][:40]}..."
                            )

               

                if new_posts == 0:
                    logger.info("  Aucun nouveau document")
                else:
                    logger.info(f"  ✓ {new_posts} nouveaux documents")

                logger.info(f"  Attente {interval}s...")
                cycle += 1
                time.sleep(interval)

        except KeyboardInterrupt:
            logger.info("\n✓ Arrêté")
        finally:
            self.producer.close()
            self.save_seen_posts()
            logger.info(f"✓ Total posts vus: {len(self.seen_posts)}")


def main():
    producer = SimpleProducer()

    total = producer.collect_initial()

    if total > 0:
        print("\n" + "=" * 60)
        print(f"✓ {total} documents collectés!")
        print("=" * 60)

        choice = input("\nDémarrer streaming? (y/n): ")
        if choice.lower() == 'y':
            producer.stream_realtime(interval=300)
    else:
        print("\n❌ Aucun post collecté")


if __name__ == "__main__":
    main()
