"""Local CodeBERT inference for PostgreSQL SQL errors."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import torch
from transformers import AutoModelForSequenceClassification, AutoTokenizer


PROJECT_ROOT = Path(__file__).resolve().parents[3]
DEFAULT_MODEL_DIR = (
    PROJECT_ROOT / "models" / "error_classifier" / "codebert"
)

LABEL_TO_CATEGORY = {
    "syntax_error": "SYNTAX_ERROR",
    "invalid_table": "INVALID_TABLE",
    "invalid_column": "INVALID_COLUMN",
    "wrong_join": "JOIN_ERROR",
    "missing_group_by": "GROUP_BY_ERROR",
}


class CodeBERTClassifier:
    """Classify PostgreSQL SQL errors using a locally trained CodeBERT model."""

    def __init__(
        self,
        model_dir: str | Path = DEFAULT_MODEL_DIR,
        max_length: int = 256,
        device: str | None = None,
    ) -> None:
        self.model_dir = Path(model_dir)
        self.max_length = max_length
        self.device = torch.device(
            device or ("cuda" if torch.cuda.is_available() else "cpu")
        )

        if not self.model_dir.is_dir():
            raise FileNotFoundError(
                f"CodeBERT model directory not found: {self.model_dir}"
            )

        mapping_path = self.model_dir / "label_mapping.json"
        with mapping_path.open("r", encoding="utf-8") as file:
            mapping = json.load(file)

        self.id2label = {
            int(index): label
            for index, label in mapping["id2label"].items()
        }

        self.tokenizer = AutoTokenizer.from_pretrained(
            str(self.model_dir),
            local_files_only=True,
        )

        self.model = AutoModelForSequenceClassification.from_pretrained(
            str(self.model_dir),
            local_files_only=True,
            use_safetensors=True,
        )

        self.model.to(self.device)
        self.model.eval()

        if self.model.config.num_labels != len(self.id2label):
            raise ValueError("Model output size does not match label mapping.")

    def predict(self, sql: str, error_message: str) -> dict[str, Any]:
        """Return the predicted error label, category, confidence and probabilities."""

        if not isinstance(sql, str) or not sql.strip():
            raise ValueError("sql must be a non-empty string.")

        if not isinstance(error_message, str) or not error_message.strip():
            raise ValueError("error_message must be a non-empty string.")

        model_input = (
            f"SQL Query: {sql.strip()}\n"
            f"Error Message: {error_message.strip()}"
        )

        inputs = self.tokenizer(
            model_input,
            return_tensors="pt",
            truncation=True,
            max_length=self.max_length,
        )

        inputs = {
            name: tensor.to(self.device)
            for name, tensor in inputs.items()
        }

        with torch.inference_mode():
            logits = self.model(**inputs).logits
            probabilities_tensor = torch.softmax(logits, dim=-1)[0]

        probabilities = probabilities_tensor.cpu().tolist()
        predicted_id = int(probabilities_tensor.argmax().item())
        predicted_label = self.id2label[predicted_id]

        return {
            "predicted_label": predicted_label,
            "error_category": LABEL_TO_CATEGORY[predicted_label],
            "confidence": float(probabilities[predicted_id]),
            "probabilities": {
                self.id2label[index]: float(probability)
                for index, probability in enumerate(probabilities)
            },
            "model": "codebert",
            "database": "postgresql",
        }
