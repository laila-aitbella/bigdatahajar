# """
# Script de test pour vérifier Yahoo Finance et la connexion
# """
# import yfinance as yf
# from datetime import datetime

# def test_yahoo_finance():
#     """Test de l'API Yahoo Finance pour TESLA"""
#     print("=" * 60)
#     print("🧪 TEST YAHOO FINANCE - TESLA")
#     print("=" * 60)
    
#     try:
#         # Créer le ticker
#         tesla = yf.Ticker("TSLA")
        
#         # Récupérer les infos générales
#         info = tesla.fast_info
#         print(f"\n✅ Entreprise: {info.get('longName', 'N/A')}")
#         print(f"✅ Secteur: {info.get('sector', 'N/A')}")
#         print(f"✅ Prix actuel: ${info.get('currentPrice', 'N/A')}")
#         print(f"✅ Market Cap: ${info.get('marketCap', 0):,}")
        
#         # Récupérer les données récentes
#         print("\n📊 Récupération des données du jour...")
#         data = tesla.history(period='1d', interval='1m')
        
#         if not data.empty:
#             print(f"✅ Données récupérées: {len(data)} points")
#             print(f"✅ Dernier prix: ${data['Close'].iloc[-1]:.2f}")
#             print(f"✅ Volume: {data['Volume'].iloc[-1]:,}")
#             print(f"✅ High: ${data['High'].max():.2f}")
#             print(f"✅ Low: ${data['Low'].min():.2f}")
#         else:
#             print("⚠️  Aucune donnée disponible (marché fermé?)")
        
#         print("\n" + "=" * 60)
#         print("✅ TOUS LES TESTS PASSÉS!")
#         print("=" * 60)
#         return True
        
#     except Exception as e:
#         print(f"\n❌ ERREUR: {e}")
#         return False

# if __name__ == "__main__":
#     test_yahoo_finance()

###################################
"""
Script de test pour vérifier Yahoo Finance et la connexion
"""
import yfinance as yf
from datetime import datetime
import requests

# IMPORTANT: Configurer les headers pour éviter le blocage
import sys
if hasattr(sys.modules['yfinance'], 'shared'):
    yf.shared._YAHOO_HEADERS = {
        'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/91.0.4472.124 Safari/537.36'
    }

def test_yahoo_finance():
    """Test de l'API Yahoo Finance pour TESLA"""
    print("=" * 60)
    print("🧪 TEST YAHOO FINANCE - TESLA")
    print("=" * 60)
    
    try:
        print("\n🔍 Méthode 1 : Ticker().info")
        print("-" * 60)
        
        # Créer le ticker avec session personnalisée
        tesla = yf.Ticker("TSLA")
        
        # Essayer de récupérer les infos
        try:
            info = tesla.info
            if info and len(info) > 1:  # Vérifier que info n'est pas vide
                print(f"✅ Entreprise: {info.get('longName', 'N/A')}")
                print(f"✅ Secteur: {info.get('sector', 'N/A')}")
                print(f"✅ Prix actuel: ${info.get('currentPrice', 'N/A')}")
                print(f"✅ Market Cap: ${info.get('marketCap', 0):,}")
            else:
                print("⚠️  Info vide, passons à la méthode 2...")
        except Exception as e:
            print(f"⚠️  Erreur avec .info: {e}")
            print("   Passons à la méthode 2...")
        
        print("\n🔍 Méthode 2 : Ticker().history() - Données Historiques")
        print("-" * 60)
        
        # Essayer avec des données historiques (plus fiable)
        data = tesla.history(period='5d')  # 5 derniers jours
        
        if not data.empty:
            print(f"✅ Données récupérées: {len(data)} jours")
            print(f"✅ Dernier jour disponible: {data.index[-1].date()}")
            print(f"✅ Dernier prix de clôture: ${data['Close'].iloc[-1]:.2f}")
            print(f"✅ Volume: {data['Volume'].iloc[-1]:,}")
            print(f"✅ High: ${data['High'].iloc[-1]:.2f}")
            print(f"✅ Low: ${data['Low'].iloc[-1]:.2f}")
            
            # Afficher les 3 derniers jours
            print("\n📊 Derniers prix de clôture:")
            for date, row in data.tail(3).iterrows():
                print(f"   {date.date()}: ${row['Close']:.2f}")
            
            print("\n" + "=" * 60)
            print("✅ TEST RÉUSSI avec history()!")
            print("=" * 60)
            return True
        else:
            print("❌ Aucune donnée historique disponible")
            
        print("\n🔍 Méthode 3 : Test de connexion directe")
        print("-" * 60)
        
        # Tester la connexion à Yahoo Finance
        test_url = "https://query1.finance.yahoo.com/v8/finance/chart/TSLA"
        headers = {
            'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36'
        }
        response = requests.get(test_url, headers=headers, timeout=10)
        
        print(f"   Status Code: {response.status_code}")
        if response.status_code == 200:
            print("   ✅ Connexion Yahoo Finance OK")
        else:
            print(f"   ❌ Erreur de connexion: {response.status_code}")
        
        return False
        
    except Exception as e:
        print(f"\n❌ ERREUR GÉNÉRALE: {e}")
        import traceback
        traceback.print_exc()
        return False

if __name__ == "__main__":
    success = test_yahoo_finance()
    
    if not success:
        print("\n" + "=" * 60)
        print("🔧 SOLUTIONS À ESSAYER:")
        print("=" * 60)
        print("1. pip install --upgrade yfinance")
        print("2. Utiliser un VPN si blocage géographique")
        print("3. Attendre quelques minutes (rate limiting)")
        print("4. Essayer avec un autre ticker: AAPL, MSFT, etc.")