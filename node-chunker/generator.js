const fs = require('fs');

console.log('Generating a 50MB file, please wait...');

const writeStream = fs.createWriteStream('input.txt');
const lineOfText = 'Node.js is awesome and streams are incredibly powerful for managing memory!\n';

for (let i = 0; i < 500000; i++) {
    writeStream.write(lineOfText);
}

writeStream.end();

writeStream.on('finish', () => {
    console.log('Success! Created a 50MB file named input.txt.');
});