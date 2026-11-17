#!/bin/bash

git config core.hooksPath .githooks
chmod +x .githooks/pre-push
chmod +x .githooks/pre-commit
