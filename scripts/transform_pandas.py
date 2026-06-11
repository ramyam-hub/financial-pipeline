# ================================================
# transform_pandas.py - Big Data Transform
# Project: Financial Big Data Pipeline  
# Author: Ramya | Senior Data Engineer
# ================================================

import pandas as pd
import sqlite3
import os

os.makedirs('output', exist_ok=True)

def transform_data():
    print("📥 Loading 100,000 transactions...")
    df = pd.read_csv('data/transactions.csv')
    print(f"✅ Loaded {len(df):,} records")

    # Add risk score
    print("⚙️ Calculating fraud risk scores...")
    def get_risk(amount):
        if amount > 10000: return 90
        elif amount > 5000: return 70
        elif amount > 1000: return 40
        else: return 10

    df['risk_score'] = df['amount'].apply(get_risk)
    df['risk_category'] = df['risk_score'].apply(
        lambda x: 'HIGH' if x >= 90 
        else 'MEDIUM' if x >= 70 
        else 'LOW'
    )

    # Fraud analysis
    fraud_df = df[df['is_fraud'] == 1]
    print(f"🚨 Fraud transactions: {len(fraud_df):,}")

    # Analysis 1 - By bank
    print("\n📊 Fraud by Bank:")
    bank_analysis = df.groupby('bank').agg(
        total=('transaction_id', 'count'),
        fraud_count=('is_fraud', 'sum'),
        avg_amount=('amount', 'mean')
    ).round(2).sort_values('fraud_count', ascending=False)
    print(bank_analysis)

    # Analysis 2 - By category
    print("\n📊 Fraud by Category:")
    cat_analysis = df.groupby('category').agg(
        fraud_count=('is_fraud', 'sum'),
        avg_amount=('amount', 'mean')
    ).round(2).sort_values('fraud_count', ascending=False)
    print(cat_analysis)

    # Analysis 3 - High risk
    print("\n🔴 High Risk Transactions:")
    high_risk = df[df['risk_category'] == 'HIGH']
    print(f"Total HIGH risk: {len(high_risk):,}")

    # Save results
    fraud_df.to_csv('output/fraud_transactions.csv', 
                    index=False)
    df.to_csv('output/all_transactions_scored.csv', 
              index=False)

    # Save to SQLite
    conn = sqlite3.connect('output/financial_data.db')
    df.to_sql('transactions', conn, 
              if_exists='replace', index=False)
    fraud_df.to_sql('fraud_alerts', conn,
                    if_exists='replace', index=False)
    conn.close()

    print("\n✅ Files saved:")
    print("  📄 output/fraud_transactions.csv")
    print("  📄 output/all_transactions_scored.csv")
    print("  🗄️  output/financial_data.db")
    print("\n✅ Big Data Pipeline Complete!")
    print("Generate ✅ → Transform ✅ → Fraud Detected ✅")
    return df

if __name__ == "__main__":
    transform_data()