# app.py
from enum import Enum
import os
from pathlib import Path
import sys
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel
import torch
from transformers import AutoModel, AutoTokenizer
from transformers import DistilBertTokenizer, DistilBertForSequenceClassification
from transformers import RobertaTokenizer, RobertaForSequenceClassification
import uvicorn


class TextRequest(BaseModel):
    text: str


class ModelName(Enum):
    BERT = "distilbert-base-uncased-finetuned-sst-2-english"
    ROBERTA = "j-hartmann/emotion-english-distilroberta-base"


model_name = "j-hartmann/emotion-english-distilroberta-base"
device = torch.device("cuda" if torch.cuda.is_available() else "cpu")

base_dir = os.getenv("MODEL_DIR", "tmp")
model_dir = Path(base_dir).joinpath(model_name)
print(model_dir)
tokenizer = RobertaTokenizer.from_pretrained(model_dir)
model = RobertaForSequenceClassification.from_pretrained(model_dir)
model.to(device)

app = FastAPI()


def main(input_text: str) -> dict[str, str]:
    encoded_input = tokenizer(
        input_text, return_tensors="pt", padding=True, truncation=True
    )
    encoded_input = {key: value.to(device) for key, value in encoded_input.items()}
    output = model(**encoded_input)
    logits = output.logits.to(device)
    label = torch.argmax(logits, dim=1).to(device).item()
    emotions = ["anger", "disgust", "fear", "joy", "neutral", "sadness", "surprise"]
    emotion = emotions[label]
    return {"emotion": emotion}


@app.post("/predict")
def predict(request: TextRequest) -> dict[str, str]:
    input_text = request.text
    try:
        emotion = main(input_text)
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))
    return {"emotion": emotion}


if __name__ == "__main__":

    if os.getenv("IS_LOCAL", True):
        text = "I love programming!"
        result = main(text)
        print(result)
        sys.exit()
    uvicorn.run(app, host="0.0.0.0", port=8000)
