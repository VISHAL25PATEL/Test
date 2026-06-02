Build a production-ready AI-Powered Financial Intelligence Platform called "FinAI".

The platform should collect real-time stock market data for major companies (AAPL, MSFT, GOOGL, AMZN, TSLA, NVDA, META, JPM, NFLX, AMD) using Yahoo Finance and financial news from RSS feeds and NewsAPI.

Create a feature engineering pipeline that generates 25+ technical indicators including RSI, MACD, Bollinger Bands, ATR, OBV, VWAP, Stochastic Oscillator, Historical Volatility, and Rate of Change.

Perform financial sentiment analysis using FinBERT (ProsusAI/finbert) and aggregate daily sentiment scores with stock features.

Train XGBoost and LightGBM classification models to predict stock price direction for the next 5 trading days. Use 5-fold cross-validation and log all experiments, parameters, metrics, feature importance, and model artifacts using MLflow.

Implement a Retrieval-Augmented Generation (RAG) chatbot using ChromaDB and sentence-transformers (all-MiniLM-L6-v2). The chatbot should answer user questions based on company profiles and recent financial news using GPT-4o-mini or Claude when API keys are available.

Create a Streamlit dashboard with the following pages:

Home Dashboard
Stock Analysis
ML Predictions
AI Chatbot
MLflow Experiment Tracker
Model Monitoring

Add model monitoring using KS-Test and Population Stability Index (PSI) to detect feature drift and performance degradation over time.

Follow MLOps best practices including modular architecture, logging, configuration management, experiment tracking, caching, and model versioning.

Use Python, Streamlit, MLflow, XGBoost, LightGBM, FinBERT, ChromaDB, Plotly, Pandas, NumPy, and Scikit-Learn.
