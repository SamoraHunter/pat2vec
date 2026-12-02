"""Fine-tuning utilities for ModernBERT NLI model."""

from __future__ import annotations

import logging
from pathlib import Path
from typing import Any

logger = logging.getLogger(__name__)

try:
    import torch
except ImportError:
    pass


class NLIFineTuner:
    """Fine-tunes ModernBERT for NLI-based document classification.

    Trains the model to distinguish between entailment and not-entailment
    for document-description pairs.
    """

    def __init__(
        self,
        model_name: str = "MoritzLaurer/ModernBERT-large-zeroshot-v2.0",
        output_dir: str | Path = "/tmp/modernbert_finetuned",
        learning_rate: float = 2e-6,
        num_epochs: int = 2,
        batch_size: int = 4,
        eval_batch_size: int = 8,
        weight_decay: float = 0.01,
        warmup_ratio: float = 0.1,
    ):
        """Initialize fine-tuner.

        Args:
            model_name: Base model identifier.
            output_dir: Directory for saved checkpoints.
            learning_rate: AdamW optimizer learning rate.
            num_epochs: Training epochs.
            batch_size: Per-device training batch size.
            eval_batch_size: Per-device evaluation batch size.
            weight_decay: Weight decay for regularization.
            warmup_ratio: Fraction of steps for LR warmup.

        """
        self.model_name = model_name
        self.output_dir = Path(output_dir)
        self.output_dir.mkdir(parents=True, exist_ok=True)

        self.learning_rate = learning_rate
        self.num_epochs = num_epochs
        self.batch_size = batch_size
        self.eval_batch_size = eval_batch_size
        self.weight_decay = weight_decay
        self.warmup_ratio = warmup_ratio

        self.tokenizer: Any | None = None
        self.model: Any | None = None
        self.label2id: dict[str, int] | None = None

    def prepare_training_data(
        self,
        examples: list[dict[str, str]],
    ) -> tuple[list[dict], list[dict]]:
        """Split and encode training examples.

        Args:
            examples: List of dicts with premise, hypothesis, label.

        Returns:
            Tuple of (train_examples, eval_examples).

        """
        import random

        random.shuffle(examples)

        split_idx = int(len(examples) * 0.9)

        train_ex = examples[:split_idx]
        eval_ex = examples[split_idx:]

        return train_ex, eval_ex

    def tokenize_batch(
        self,
        examples: list[dict[str, str]],
        max_length: int = 8192,
    ) -> dict[str, Any]:
        """Tokenize a batch of NLI examples.

        Args:
            examples: List of premise/hypothesis pairs.
            max_length: Maximum sequence length.

        Returns:
            Tokenized inputs with attention masks.

        """
        premises = [e["premise"] for e in examples]
        hypotheses = [e["hypothesis"] for e in examples]

        encoded = self.tokenizer(
            premises,
            hypotheses,
            padding=True,
            truncation=True,
            max_length=max_length,
            return_tensors="pt",
        )

        labels = []
        for e in examples:
            label_str = e.get("label", "entailment")
            labels.append(self.label2id.get(label_str, 0))

        encoded["labels"] = torch.tensor(labels)

        return encoded

    def fine_tune(
        self,
        train_examples: list[dict[str, str]],
        eval_examples: list[dict[str, str]] | None = None,
    ) -> dict[str, Any]:
        """Fine-tune the NLI model.

        Args:
            train_examples: Training examples.
            eval_examples: Optional evaluation examples.

        Returns:
            Training history with loss and metrics.

        """
        from transformers import (
            AutoModelForSequenceClassification,
            AutoTokenizer,
            Trainer,
            TrainingArguments,
        )

        self.tokenizer = AutoTokenizer.from_pretrained(self.model_name)
        self.model = AutoModelForSequenceClassification.from_pretrained(
            self.model_name,
        )

        self.label2id = {
            "entailment": 0,
            "not_entailment": 1,
        }

        train_inputs = self.tokenize_batch(train_examples)
        eval_inputs = self.tokenize_batch(eval_examples) if eval_examples else None

        self.model.config.label2id = self.label2id
        self.model.config.id2label = {v: k for k, v in self.label2id.items()}

        training_args = TrainingArguments(
            output_dir=str(self.output_dir),
            learning_rate=self.learning_rate,
            per_device_train_batch_size=self.batch_size,
            per_device_eval_batch_size=self.eval_batch_size,
            num_train_epochs=self.num_epochs,
            weight_decay=self.weight_decay,
            warmup_ratio=self.warmup_ratio,
            evaluation_strategy="epoch" if eval_inputs else "no",
            save_strategy="epoch",
            load_best_model_at_end=bool(eval_inputs),
            logging_dir=str(self.output_dir / "logs"),
        )

        from torch.utils.data import Dataset

        class NLIDataset(Dataset):
            def __init__(self, encodings):
                self.encodings = encodings

            def __len__(self):
                return self.encodings.input_ids.shape[0]

            def __getitem__(self, idx):
                return {key: val[idx] for key, val in self.encodings.items()}

        train_dataset = NLIDataset(train_inputs)

        eval_dataset = None
        if eval_inputs:
            eval_dataset = NLIDataset(eval_inputs)

        trainer = Trainer(
            model=self.model,
            args=training_args,
            train_dataset=train_dataset,
            eval_dataset=eval_dataset,
        )

        logger.info("Starting fine-tuning...")
        trainer.train()

        metrics = trainer.evaluate() if eval_inputs else {}

        checkpoint_path = self.output_dir / "final_checkpoint"
        self.model.save_pretrained(checkpoint_path)
        self.tokenizer.save_pretrained(checkpoint_path)

        return {
            "training_loss": metrics.get("train_loss", None),
            "validation_metrics": metrics,
            "checkpoint_path": str(checkpoint_path),
        }

    def save_model(self, path: str | Path) -> None:
        """Save fine-tuned model.

        Args:
            path: Output directory or file path.

        """
        if self.model is None or self.tokenizer is None:
            msg = "Model not initialized"
            raise RuntimeError(msg)

        path = Path(path)
        path.mkdir(parents=True, exist_ok=True)

        self.model.save_pretrained(path)
        self.tokenizer.save_pretrained(path)

        logger.info(f"Saved model to {path}")

    def load_model(self, path: str | Path) -> None:
        """Load fine-tuned model.

        Args:
            path: Directory containing model checkpoint.

        """
        from transformers import (
            AutoModelForSequenceClassification,
            AutoTokenizer,
        )

        path = Path(path)

        self.tokenizer = AutoTokenizer.from_pretrained(path)
        self.model = AutoModelForSequenceClassification.from_pretrained(
            path,
        )

        self.label2id = self.model.config.label2id

        logger.info(f"Loaded model from {path}")
