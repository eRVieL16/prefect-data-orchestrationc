# Prefect 3.x Masterclass (20-Hour Learning Portfolio)

Repositori ini adalah implementasi praktis dari silabus [rencana-belajar-prefect-20-jam.md](rencana-belajar-prefect-20-jam.md). Setiap sesi punya folder sendiri, berisi penjelasan dan kode yang bisa dijalankan. Sesi 1 sampai 9 sudah selesai, dan sesi 10 masih berupa rencana.

## Panduan Lengkap
- 📖 [PANDUAN_EKSEKUSI_LENGKAP.md](PANDUAN_EKSEKUSI_LENGKAP.md) — Panduan tutorial menyeluruh dari Sesi 1 sampai Sesi 10.
- 📋 [rencana-belajar-prefect-20-jam.md](rencana-belajar-prefect-20-jam.md) — Rencana belajar & breakdown waktu 80/20.

## Cara Mulai Cepat

1. **Setup Lingkungan (Python 3.12):**
   ```powershell
   py -3.12 -m venv .venv
   .\.venv\Scripts\Activate.ps1
   pip install -r requirements.txt
   ```

2. **Masuk ke Sesi 1:**
   Buka folder [sesi-01/README.md](sesi-01/README.md) dan jalankan latihan pertama Anda!

## Contoh Tambahan: Sinkronisasi Stok

[flows/flow_daily_stock.py](flows/flow_daily_stock.py) menyinkronkan data stok setiap 2 menit, dan melewatinya kalau datanya tidak berubah. Di repositori ini flow tersebut berjalan dalam mode simulasi. Cara memakai pipeline sungguhan ditulis di bagian atas berkasnya.

## Menjalankan Tes

```powershell
pytest sesi-09/test_pipeline.py tests
```

Tes yang sama dijalankan otomatis oleh [GitHub Actions](.github/workflows/ci.yml) setiap kali kodenya berubah.
