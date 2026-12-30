// https://www.jenkins.io/doc/pipeline/tour/agents/
// https://www.jenkins.io/doc/book/pipeline/docker/
// https://www.jenkins.io/doc/book/pipeline/syntax/
pipeline {
  agent any
  parameters {
    choice(name: 'EDITION', choices: ['OSS', 'EE'], description: 'Edition of the CrateDB nightly to test against')
    string(name: 'CRATE_EE_RELEASE_HOST', defaultValue: '', description: 'Host of the CrateDB EE package registry, required for EDITION=EE')
  }
  environment {
    CRATE_NIGHTLY = "${params.EDITION == 'EE' ? 'ee:latest-nightly' : 'latest-nightly'}"
    // TODO: switch back to cr8 from PyPI once EE support is merged into crate/cr8
    CR8_EE = "${params.EDITION == 'EE' ? 'git+https://codeberg.org/hariso/cr8@h/support-ee-distributions' : ''}"
    CRATE_EE_TOKEN = credentials('cratedb-ee-read-token')
  }
  options {
    timeout(time: 4, unit: 'HOURS')
  }
  stages {
    stage('Check parameters') {
      steps {
        script {
          // OSS and EE runs share the build history
          currentBuild.description = params.EDITION
          if (params.EDITION == 'EE' && !params.CRATE_EE_RELEASE_HOST) {
            error('CRATE_EE_RELEASE_HOST is required for EDITION=EE')
          }
        }
      }
    }
    stage('Parallel') {
      parallel {
        stage('Lint python code') {
          agent { label 'medium && x64' }
          steps {
            checkout scm
            sh '''
              rm -rf .venv
              uv venv --python 3.14
              uv pip install mypy flake8
              find tests -name "*.py" | xargs .venv/bin/mypy --ignore-missing-imports
              find src -name "*.py" | xargs .venv/bin/mypy --ignore-missing-imports
              .venv/bin/flake8 src/ tests/
            '''
          }
        }
        stage('Python bwc-rolling-upgrade tests 5-5') {
          agent { label 'medium && x64' }
          tools { jdk 'jdk11' }
          steps {
            checkout scm
            sh '''
              rm -rf .venv
              uv venv --python 3.14
              source .venv/bin/activate
              uv pip install -U -e .
              [ -z "$CR8_EE" ] || uv pip install -U "$CR8_EE"

              (cd tests/bwc && python -m unittest -vvv test_rolling_upgrade.RollingUpgradeTest.test_rolling_upgrade_5_to_5)
            '''
          }
        }
        stage('Python bwc-rolling-upgrade tests 5-6') {
          agent { label 'medium && x64' }
          tools { jdk 'jdk17' }
          steps {
            checkout scm
            sh '''
              rm -rf .venv
              uv venv --python 3.14
              source .venv/bin/activate
              uv pip install -U -e .
              [ -z "$CR8_EE" ] || uv pip install -U "$CR8_EE"

              (cd tests/bwc && python -m unittest -vvv test_rolling_upgrade.RollingUpgradeTest.test_rolling_upgrade_5_to_6)
            '''
          }
        }
        stage('Python bwc-rolling-upgrade oid tests 6.2-6.3') {
          agent { label 'medium && x64' }
          tools { jdk 'jdk17' }
          steps {
            checkout scm
            sh '''
              rm -rf .venv
              uv venv --python 3.14
              source .venv/bin/activate
              uv pip install -U -e .
              [ -z "$CR8_EE" ] || uv pip install -U "$CR8_EE"

              (cd tests/bwc && python -m unittest -vvv test_rolling_upgrade.RollingUpgradeOidTest.test_oid_behavior_during_rolling_upgrade_6_2_to_6_3)
            '''
          }
        }
        stage('Python bwc-hotfix_downgrades tests') {
          agent { label 'medium && x64' }
          tools { jdk 'jdk17' }
          steps {
            checkout scm
            sh '''
              rm -rf .venv
              uv venv --python 3.14
              source .venv/bin/activate
              uv pip install -U -e .
              [ -z "$CR8_EE" ] || uv pip install -U "$CR8_EE"

              (cd tests/bwc && python -m unittest -vvvf test_hotfix_downgrades.py)
            '''
          }
        }
        stage('Python bwc-upgrade tests') {
          agent { label 'medium && x64' }
          tools { jdk 'jdk17' }
          steps {
            checkout scm
            sh '''
              rm -rf .venv
              uv venv --python 3.14
              source .venv/bin/activate
              uv pip install -U -e .
              [ -z "$CR8_EE" ] || uv pip install -U "$CR8_EE"

              (cd tests/bwc && python -m unittest -vvvf test_upgrade.py)
            '''
          }
        }
        stage('Python bwc-recovery tests') {
          agent { label 'medium && x64' }
          tools { jdk 'jdk17' }
          steps {
            checkout scm
            sh '''
              rm -rf .venv
              uv venv --python 3.14
              source .venv/bin/activate
              uv pip install -U -e .
              [ -z "$CR8_EE" ] || uv pip install -U "$CR8_EE"

              (cd tests/bwc && python -m unittest -vvvf test_recovery.py)
            '''
          }
        }
        stage('Python restart tests') {
          agent { label 'medium && x64' }
          steps {
            checkout scm
            sh '''
              rm -rf .venv
              uv venv --python 3.14
              source .venv/bin/activate
              uv pip install -U -e .
              [ -z "$CR8_EE" ] || uv pip install -U "$CR8_EE"

              (cd tests && python -m unittest discover -vvvf -s restart)
            '''
          }
        }
        stage('Python startup tests') {
          agent { label 'medium && x64' }
          steps {
            checkout scm
            sh '''
              rm -rf .venv
              uv venv --python 3.14
              source .venv/bin/activate
              uv pip install -U -e .
              [ -z "$CR8_EE" ] || uv pip install -U "$CR8_EE"

              (cd tests && python -m unittest discover -vvvf -s startup)
            '''
          }
        }
        stage('Python sqllogic tests') {
          agent { label 'medium && x64' }
          steps {
            checkout scm
            sh '''
              rm -rf .venv
              uv venv --python 3.14
              source .venv/bin/activate
              uv pip install -U -e .
              [ -z "$CR8_EE" ] || uv pip install -U "$CR8_EE"

              git submodule update --init
              (cd tests && python -m unittest discover -vvvf -s sqllogic)
            '''
          }
        }
        stage('Python mixed-cluster sqllogic tests') {
          agent { label 'medium && x64' }
          steps {
            checkout scm
            sh '''
              rm -rf .venv
              uv venv --python 3.14
              source .venv/bin/activate
              uv pip install -U -e .
              [ -z "$CR8_EE" ] || uv pip install -U "$CR8_EE"

              (cd tests && python -m unittest sqllogic/test_sqllogic_mixed_cluster.py)
            '''
          }
        }
        stage('Python client tests') {
          agent { label 'medium && x64' }
          steps {
            checkout scm
            sh '''
              rm -rf .venv
              uv venv --python 3.14
              source .venv/bin/activate
              uv pip install -U -e .
              [ -z "$CR8_EE" ] || uv pip install -U "$CR8_EE"

              (cd tests && python -m unittest discover -vvvf -s client_tests)
            '''
          }
        }
        stage('Go client tests') {
          agent {
            dockerfile {
              label 'docker && x64'
              filename 'tests/client_tests/go/Dockerfile'
            }
          }
          steps {
            checkout scm
            sh '''
              export HOME=$(pwd)
              export LANG=en_US.UTF-8
              test -d env && rm -rf env
              python3 -m venv env
              . env/bin/activate
              python -m pip install -U "${CR8_EE:-cr8}" crash
              cd ${HOME}/tests/client_tests/go
              test -f go.mod && rm go.mod
              test -f go.sum && rm go.sum
              ./run.sh
            '''
          }
        }
        stage('Haskell client tests') {
          agent {
            dockerfile {
              label 'docker && x64'
              filename 'tests/client_tests/haskell/Dockerfile'
            }
          }
          steps {
            checkout scm
            sh '''
              export HOME=$(pwd)
              export LANG=en_US.UTF-8

              test -d env && rm -rf env
              python3.14 -m venv env
              . env/bin/activate
              python -m pip install -U "${CR8_EE:-cr8}"
              ./tests/client_tests/haskell/run.sh
            '''
          }
        }
        stage('Stock JDBC tests') {
          agent { label 'medium && x64' }
          tools { jdk 'jdk11' }
          steps {
            checkout scm
            sh '''
              (cd tests/client_tests/stock_jdbc && ./gradlew test)
            '''
          }
        }
        stage('Vertx tests') {
          agent { label 'medium && x64' }
          tools { jdk 'jdk17' }
          steps {
            checkout scm
            sh '''
              rm -rf .venv
              uv venv --python 3.14
              source .venv/bin/activate
              uv pip install -U -e .
              [ -z "$CR8_EE" ] || uv pip install -U "$CR8_EE"
              (cd tests/client_tests/vertx && ./run.sh)
            '''
          }
        }
        stage('Rust client tests') {
          agent {
            dockerfile {
              label 'docker && x64'
            }
          }
          steps {
            sh '''
              export HOME=$(pwd)
              export LANG=en_US.UTF-8
              test -d env && rm -rf env
              python3 -m venv env
              . env/bin/activate
              python -m pip install -U "${CR8_EE:-cr8}"
              (cd tests/client_tests/rust/ && ./run.sh)
            '''
          }
        }
        stage('Node.js client tests') {
          agent {
            dockerfile {
              label 'docker && x64'
              filename 'tests/client_tests/node-postgres/Dockerfile'
            }
          }
          steps {

            // We need to explicitly checkout from SCM here.
            checkout scm

            echo "Running job ${env.JOB_NAME}"

            sh label: 'Invoking test recipe', script: '''
              # Environment information.
              echo "Hostname: $(hostname -f)"
              echo "Node.js version: $(node --version)"

              # Setup `cr8`.
              test -d env && rm -rf env
              python3 -m venv env
              . env/bin/activate
              python -m pip install -U "${CR8_EE:-cr8}"

              # Get ready.
              cd tests/client_tests/node-postgres

              # Install test prerequisites.
              npm install --verbose

              # CrateDB needs a locale setting.
              export LANG=en_US.UTF-8
              ./run.sh
            '''
          }
        }
        stage('npgsql client tests') {
          agent {
            dockerfile {
              label 'docker && x64'
              filename 'tests/client_tests/stock_npgsql/Dockerfile'
            }
          }
          steps {
            checkout scm
            sh '''
              export HOME=$(pwd)
              export LANG=en_US.UTF-8
              test -d env && rm -rf env
              python3 -m venv env
              . env/bin/activate
              python -m pip install -U "${CR8_EE:-cr8}"
              (cd tests/client_tests/stock_npgsql && ./run.sh)
            '''
          }
        }
        stage('kafka-connect jdbc tests') {
          agent {
            label 'docker && medium && x64'
          }
          steps {
            checkout scm
            sh '''
              (cd tests/kafka-connect-jdbc/ && ./run.sh)
            '''
          }
        }
      }
    }
  }
  post {
    cleanup {
      deleteDir()  /* clean up our workspace */
    }
  }
}
