import os

from app import create_app

app = create_app()

if __name__ == "__main__":          # execução local: PORT=5001 python wsgi.py
    app.run(host="0.0.0.0", port=int(os.environ.get("PORT", 5000)), threaded=True)
