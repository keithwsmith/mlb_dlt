"""
train_lora.py

Fine-tunes a causal language model on a small Q&A dataset using LoRA
(Low-Rank Adaptation). Only a small adapter is trained and saved - the
base model's weights are frozen and untouched.

Usage:
    python train_lora.py \
        --base_model Qwen/Qwen2.5-Coder-7B-Insruct \
        --data_path data/qa_examples.jsonl \
        --output_dir ./lora-adapter \
        --epochs 3

Swap --base_model for whatever model your app.py already loads. This
script only assumes it's a causal ("decoder-only") HF model with a chat
template - which covers the large majority of current open models
(Llama, Qwen, Mistral, Gemma, Phi, etc.).
"""

import argparse
import json

import torch
from datasets import Dataset
from peft import LoraConfig, get_peft_model
from transformers import (
    AutoModelForCausalLM,
    AutoTokenizer,
    DataCollatorForLanguageModeling,
    Trainer,
    TrainingArguments,
)


def load_qa_dataset(path, tokenizer, max_length=512):
    """
    Reads a JSONL file of {"instruction": ..., "response": ...} pairs,
    formats each as a chat exchange using the model's own chat template
    (so formatting matches whatever the base model expects at inference
    time), and tokenizes it.
    """
    examples = []
    with open(path, "r", encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if not line:
                continue
            examples.append(json.loads(line))

    def format_example(example):
        messages = [
            {"role": "user", "content": example["instruction"]},
            {"role": "assistant", "content": example["response"]},
        ]
        # add_generation_prompt=False because we want the FULL exchange
        # (question + answer) for training, not a prompt to continue from.
        text = tokenizer.apply_chat_template(messages, tokenize=False, add_generation_prompt=False)
        return {"text": text}

    formatted = [format_example(ex) for ex in examples]
    dataset = Dataset.from_list(formatted)

    def tokenize(batch):
        tokenized = tokenizer(
            batch["text"],
            truncation=True,
            max_length=max_length,
            padding="max_length",
        )
        # For causal LM fine-tuning, labels are the same as input_ids;
        # the model learns to predict the next token throughout the
        # whole formatted exchange.
        tokenized["labels"] = tokenized["input_ids"].copy()
        return tokenized

    return dataset.map(tokenize, batched=True, remove_columns=dataset.column_names)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--base_model", required=True, help="HF model id or local path, e.g. Qwen/Qwen2.5-1.5B-Instruct")
    parser.add_argument("--data_path", default="data/qa_examples.jsonl")
    parser.add_argument("--output_dir", default="./lora-adapter")
    parser.add_argument("--epochs", type=int, default=3)
    parser.add_argument("--batch_size", type=int, default=2)
    parser.add_argument("--learning_rate", type=float, default=2e-4)
    parser.add_argument("--lora_r", type=int, default=8, help="LoRA rank - higher = more capacity, more params")
    parser.add_argument("--lora_alpha", type=int, default=16)
    parser.add_argument("--lora_dropout", type=float, default=0.05)
    parser.add_argument("--load_in_4bit", action="store_true", help="Quantize the base model to save VRAM (needs bitsandbytes)")
    args = parser.parse_args()

    print(f"Loading tokenizer and base model: {args.base_model}")
    tokenizer = AutoTokenizer.from_pretrained(args.base_model)
    if tokenizer.pad_token is None:
        tokenizer.pad_token = tokenizer.eos_token

    model_kwargs = {"torch_dtype": torch.bfloat16 if torch.cuda.is_available() else torch.float32}

    if args.load_in_4bit:
        from transformers import BitsAndBytesConfig

        model_kwargs["quantization_config"] = BitsAndBytesConfig(
            load_in_4bit=True,
            bnb_4bit_compute_dtype=torch.bfloat16,
            bnb_4bit_use_double_quant=True,
            bnb_4bit_quant_type="nf4",
        )
        model_kwargs["device_map"] = "auto"

    model = AutoModelForCausalLM.from_pretrained(args.base_model, **model_kwargs)

    if not args.load_in_4bit and torch.cuda.is_available():
        model = model.to("cuda")

    # ---- Attach the LoRA adapter ----
    # target_modules covers the attention projection layers present in
    # most current architectures (Llama/Qwen/Mistral-family naming).
    # If get_peft_model complains it found none of these, check your
    # model's module names (model.named_modules()) and adjust.
    lora_config = LoraConfig(
        r=args.lora_r,
        lora_alpha=args.lora_alpha,
        lora_dropout=args.lora_dropout,
        bias="none",
        task_type="CAUSAL_LM",
        target_modules=["q_proj", "k_proj", "v_proj", "o_proj"],
    )
    model = get_peft_model(model, lora_config)
    model.print_trainable_parameters()  # sanity check - should be a small fraction of total params

    print(f"Loading and tokenizing dataset: {args.data_path}")
    dataset = load_qa_dataset(args.data_path, tokenizer)

    training_args = TrainingArguments(
        output_dir=args.output_dir,
        num_train_epochs=args.epochs,
        per_device_train_batch_size=args.batch_size,
        gradient_accumulation_steps=4,
        learning_rate=args.learning_rate,
        logging_steps=1,
        save_strategy="epoch",
        bf16=torch.cuda.is_available(),
        report_to="none",
    )

    trainer = Trainer(
        model=model,
        args=training_args,
        train_dataset=dataset,
        data_collator=DataCollatorForLanguageModeling(tokenizer, mlm=False),
    )

    trainer.train()

    print(f"Saving LoRA adapter to {args.output_dir}")
    model.save_pretrained(args.output_dir)
    tokenizer.save_pretrained(args.output_dir)
    print("Done. Point app.py's ADAPTER_PATH at this directory.")


if __name__ == "__main__":
    main()
