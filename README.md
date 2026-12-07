# upi-recon-pipeline
A daily batch pipeline that reconciles UPI/payment transactions across three sources (platform ledger, NPCI/acquirer settlement report, bank credits), flags every mismatch, and serves merchant settlement reports through a FastAPI layer.
