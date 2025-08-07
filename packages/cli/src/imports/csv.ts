import chalk from "chalk";
import ora from "ora";
import {
  AirdropError,
  AirdropErrorCode,
  csvToPublicKeys,
  logger,
} from "helius-airship-core";
import fs from "fs-extra";
import fileSelector from "inquirer-file-selector";
import { PublicKey } from "@solana/web3.js";

import { parse } from "csv-parse";

let csvPath: string ;


export async function csv(): Promise<PublicKey[]> {
  csvPath = await fileSelector({
    message: "Select CSV to import:",
    hideNonMatch: true,
    match: (file) => file.name.endsWith(".csv"),
    allowCancel: true,
  }).catch((error) => {
    if (error.name === "ExitPromptError") {
      console.log(chalk.green("Exiting..."));
      process.exit(0);
    }
  });

  // Get the airdrop CSV file
  const spinner = ora(`Importing ${csvPath}`);

  logger.info(`Importing ${csvPath}`);

  // Import the CSV file and create the airdrop queue
  try {
    spinner.start(); // Start the spinner
    const csvFile = fs.readFileSync(csvPath!, "utf8");
    const addresses = csvToPublicKeys(csvFile);
    spinner.succeed(`Imported ${addresses.length} addresses`);
    // return addresses;
    return addresses;
  } catch (error) {
    if (error instanceof AirdropError) {
      switch (error.code) {
        case AirdropErrorCode.airdropNoAddresses:
          spinner.fail(chalk.red(error.message));
          break;
        case AirdropErrorCode.airdopAddressInvalid:
          spinner.fail(chalk.red(error.message));
          if (error.message.endsWith("on row 1")) {
            console.log(
              chalk.yellow(
                "Please make sure the CSV file has a",
                chalk.underline.bold.yellow("address"),
                "header row."
              )
            );
          }
          break;
        default:
          spinner.fail(chalk.red(error.message));
          break;
      }
    }
    process.exit(0);
  }
}



export async function csvReadAmounts (token: any){
  const records = []
  const parser = fs
  .createReadStream(`${csvPath}`)
  .pipe(parse({
    // CSV options if any
    from_line: 2
  }));
  for await (const record of parser) {
    // Work with each record
    record[1] = BigInt(Number.parseFloat(record[1]!) * 10 ** token.decimals)
    records.push(record)
  }
  return records
}



export async function csvReadX() {

  // Get the airdrop CSV file
  const spinner = ora(`Importing ${csvPath}`);

  logger.info(`Importing ${csvPath}`);

  // Import the CSV file and create the airdrop queue
  try {
    spinner.start(); // Start the spinner
    // const csvFile = fs.readFileSync(csvPath!, "utf8");

    // console.log("[csvRead.csvFile]: ", csvFile)


    const records = [];
    // fs.createReadStream(csvFile) // Replace 'data.csv' with your file path
    // fs.createReadStream(csvPath) // Replace 'data.csv' with your file path
    const csvFile = fs.readFileSync(csvPath!, "utf8")
    .pipe(parse({
            delimiter: ',', // Specify the delimiter if not comma
            columns: true,  // Treat the first row as headers and parse rows into objects
            skip_empty_lines: true // Ignore empty lines
        }))
        .on('data', (data) => records.push(data))
        .on('end', () => {
            console.log('CSV file successfully processed:', records);
        })
        .on('error', (err) => {
            console.error('Error parsing CSV:', err);
        });
    console.log("[csvRead.records]: ", records)


    // const addresses = csvToPublicKeys(csvFile);
    spinner.succeed(`Imported ${addresses.length} addresses`);
    // return addresses;
    return addresses;
  } catch (error) {
    if (error instanceof AirdropError) {
      switch (error.code) {
        case AirdropErrorCode.airdropNoAddresses:
          spinner.fail(chalk.red(error.message));
          break;
        case AirdropErrorCode.airdopAddressInvalid:
          spinner.fail(chalk.red(error.message));
          if (error.message.endsWith("on row 1")) {
            console.log(
              chalk.yellow(
                "Please make sure the CSV file has a",
                chalk.underline.bold.yellow("address"),
                "header row."
              )
            );
          }
          break;
        default:
          spinner.fail(chalk.red(error.message));
          break;
      }
    }
    process.exit(0);
  }
}

