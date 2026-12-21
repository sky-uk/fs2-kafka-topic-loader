addCommandAlias("checkFix", "scalafixAll --check OrganizeImports; scalafixAll --check")
addCommandAlias("runFix", "scalafixAll OrganizeImports; scalafixAll")
addCommandAlias("checkFmt", "scalafmtCheckAll; scalafmtSbtCheck")
addCommandAlias("runFmt", "scalafmtAll; scalafmtSbt")
addCommandAlias("checkLint", "checkFmt; checkFix")
addCommandAlias("runLint", "runFmt; runFix")

addCommandAlias("prBuild", "project root; checkLint; +test; project it; checkLint; test")
addCommandAlias("cdBuild", "prBuild; project root; ci-release")
