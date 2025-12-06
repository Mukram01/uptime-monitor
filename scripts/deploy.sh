#!/bin/bash
cd infra
sam build
sam deploy --guided
